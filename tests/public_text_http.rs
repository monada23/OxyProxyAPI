use axum::{
    Router,
    body::{Body, to_bytes},
    routing::post,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, RequestContext, coordinator::Coordinator},
    home::{
        HomeClient, HomeConfig,
        lifecycle::HomeRuntime,
        resp::{Connection, Frame},
    },
    http::public::{inference::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    plugin::{
        HostCallContext, HostDispatcher, NativePlugin, adapters::PluginAdapter,
        stream::StreamBridge,
    },
    providers::{ProviderExecutor, openai::OpenAiCompatProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{
        RuntimeTasks,
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
    },
    scheduler::{Scheduler, SchedulerConfig, Strategy},
    transport::Transport,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    process::Command,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::{io::AsyncWriteExt, sync::mpsc};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

struct Publisher(mpsc::UnboundedSender<oxyproxy_api::plugin::services::UsageRecord>);
impl oxyproxy_api::core::usage_publication::UsagePublisher for Publisher {
    fn publish<'a>(
        &'a self,
        record: oxyproxy_api::plugin::services::UsageRecord,
        _: CancellationToken,
    ) -> oxyproxy_api::core::usage_publication::PublishFuture<'a> {
        Box::pin(async move {
            let _ = self.0.send(record);
        })
    }
}
struct Event {
    name: String,
    request: Value,
    context: Option<Arc<RequestContext>>,
}
struct Fixture {
    _directory: tempfile::TempDir,
    state: Arc<PublicState>,
    adapter: Arc<PluginAdapter>,
    stream_interceptor: Arc<PluginAdapter>,
    events: mpsc::UnboundedReceiver<Event>,
    publications: mpsc::UnboundedReceiver<oxyproxy_api::plugin::services::UsageRecord>,
}
impl Fixture {
    async fn new() -> Self {
        Self::with_auth("public-text", "").await
    }
    async fn with_auth(id: &str, flags: &str) -> Self {
        Self::with_auth_priority(id, flags, 0).await
    }
    async fn with_auth_priority(id: &str, flags: &str, priority: i64) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let library = directory.path().join(if cfg!(target_os = "macos") {
            "fixture.dylib"
        } else {
            "fixture.so"
        });
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC", "-pthread"][..]
            } else {
                &["-shared", "-fPIC", "-pthread"][..]
            })
            .arg(format!(
                "-DAUTH_FLAGS={}",
                serde_json::to_string(flags).unwrap()
            ))
            .arg("tests/fixtures/compat/public_text/native.c")
            .arg("-o")
            .arg(&library)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (sender, events) = mpsc::unbounded_channel();
        let callback: Arc<HostDispatcher> =
            Arc::new(move |context: HostCallContext, method, bytes| {
                assert_eq!(method, "host.log");
                let value: Value = serde_json::from_slice(bytes).unwrap();
                sender
                    .send(Event {
                        name: value["event"].as_str().unwrap().into(),
                        request: value["request"].clone(),
                        context: context.request_context,
                    })
                    .unwrap();
                Ok(br#"{"ok":true,"result":{}}"#.to_vec())
            });
        let bridge = StreamBridge::new(tokio::runtime::Handle::current(), callback);
        let native = NativePlugin::load(id, &library, bridge.dispatcher()).unwrap();
        let adapter = PluginAdapter::register(
            native,
            CancellationToken::new(),
            format!("priority: {priority}").as_bytes(),
        )
        .await
        .unwrap();
        let stream_library = directory.path().join(if cfg!(target_os = "macos") {
            "stream-interceptor.dylib"
        } else {
            "stream-interceptor.so"
        });
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg("tests/fixtures/compat/public_text/stream_interceptor.c")
            .arg("-o")
            .arg(&stream_library)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stream_native =
            NativePlugin::load("stream-interceptor", &stream_library, bridge.dispatcher()).unwrap();
        let stream_interceptor =
            PluginAdapter::register(stream_native, CancellationToken::new(), b"plugins: []")
                .await
                .unwrap();
        let config =
            Arc::new(Config::parse_yaml(b"port: 0\napi-keys:\n - config-secret\n").unwrap());
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
            strategy: Strategy::FillFirst,
            ..Default::default()
        }));
        let registry = Arc::new(ModelRegistry::default());
        let credentials = [
            ("c1", "fixture", vec!["public", "claude-native"]),
            ("c2", "fixture", vec!["public", "hidden"]),
            ("c3", "other", vec!["outsider"]),
            ("c4", "gemini-interactions", vec!["gemini-2.5-flash"]),
        ];
        for (id, provider, models) in credentials {
            registry.register(
                Arc::from(id),
                Arc::from(provider),
                models
                    .iter()
                    .map(|model| {
                        Arc::new(ModelInfo {
                            id: Arc::from(*model),
                            created: 123,
                            owned_by: Arc::from(provider),
                            metadata: BTreeMap::from([(
                                "display_name".into(),
                                json!(format!("Display {model}")),
                            )]),
                            ..Default::default()
                        })
                    })
                    .collect(),
            );
            scheduler
                .register(Arc::new(CredentialSnapshot {
                    id: Arc::from(id),
                    provider: Arc::from(provider),
                    status: "active".into(),
                    models: models.into_iter().map(Arc::from).collect(),
                    capacity: 8,
                    ..Default::default()
                }))
                .unwrap();
        }
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: true,
            commercial_mode: false,
            error_logs_max_files: 10,
            logs_max_total_size_mb: 0,
            directory: directory.path().join("logs"),
            version: "fixture".into(),
        }));
        let coordinator = Arc::new(Coordinator::new(
            config.clone(),
            scheduler,
            registry,
            Arc::new(RuntimeTasks::default()),
        ));
        coordinator.set_logger(logger.clone());
        let (publisher, publications) = mpsc::unbounded_channel();
        coordinator.set_usage_publisher(Some(Arc::new(Publisher(publisher))));
        for provider in ["fixture", "other", "gemini-interactions"] {
            coordinator.register_plugin_executor(
                Arc::from(provider),
                adapter.clone(),
                bridge.clone(),
                Arc::new(Catalogs::embedded().unwrap()),
                Arc::from([]),
            );
        }
        coordinator.set_plugins(Arc::from([adapter.clone()]));
        let state = Arc::new(PublicState {
            coordinator,
            logger,
            config: Arc::new(RwLock::new(config)),
            catalogs: Arc::new(Catalogs::embedded().unwrap()),
            home: None,
            plugins: Arc::new(RwLock::new(Arc::from([adapter.clone()]))),
        });
        Self {
            _directory: directory,
            state,
            adapter,
            stream_interceptor,
            events,
            publications,
        }
    }
    fn enable_passthrough_headers(&self) {
        let mut config = self.state.config.read().unwrap().as_ref().clone();
        config.value["passthrough-headers"] = json!(true);
        let config = Arc::new(config);
        self.state.coordinator.set_config(config.clone());
        *self.state.config.write().unwrap() = config;
    }
    async fn enable_stream_interception(
        &self,
        drop_first: bool,
        replacement: &[u8],
        hold_first: bool,
    ) {
        self.stream_interceptor.native.rpc::<Value>(
            CancellationToken::new(),
            "fixture.configure_stream",
            &json!({"enabled":true,"drop_first":drop_first,"body":STANDARD.encode(replacement)}),
        ).await.unwrap();
        self.adapter.native.rpc::<Value>(
            CancellationToken::new(), "fixture.configure_interception", &json!({
                "hold_first":hold_first,
                "body":STANDARD.encode(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"chain-middle\"},\"finish_reason\":null}]}\n\n"),
            }),
        ).await.unwrap();
        self.state.coordinator.set_plugins(Arc::from([
            self.adapter.clone(),
            self.stream_interceptor.clone(),
        ]));
    }
    async fn event(&mut self, name: &str) -> Event {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let event = self.events.recv().await.unwrap();
                if event.name == name {
                    return event;
                }
            }
        })
        .await
        .unwrap()
    }
    async fn call(&self, path: &str, body: Value) -> axum::response::Response {
        self.call_headers(path, body, &[("authorization", "Bearer config-secret")])
            .await
    }
    async fn call_headers(
        &self,
        path: &str,
        body: Value,
        headers: &[(&str, &str)],
    ) -> axum::response::Response {
        let mut request = Request::builder()
            .method(if body.is_null() { "GET" } else { "POST" })
            .uri(path)
            .header("content-type", "application/json");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        tokio::time::timeout(
            Duration::from_secs(3),
            routes(self.state.clone()).oneshot(
                request
                    .body(if body.is_null() {
                        Body::empty()
                    } else {
                        Body::from(body.to_string())
                    })
                    .unwrap(),
            ),
        )
        .await
        .unwrap()
        .unwrap()
    }
}

#[tokio::test]
async fn compressed_request_logs_apply_their_own_decoded_capture_limit() {
    use std::io::Write;
    let fixture = Fixture::new().await;
    let raw = vec![b'x'; (32 << 20) + 1];
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gzip.write_all(&raw).unwrap();
    let request = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("authorization", "Bearer config-secret")
        .header("content-type", "application/json")
        .header("content-encoding", "gzip")
        .body(Body::from(gzip.finish().unwrap()))
        .unwrap();
    let public = oxyproxy_api::http::public::request::read_request(&fixture.state, request)
        .await
        .unwrap();
    assert_eq!(public.body.as_ref(), raw.as_slice());
    public.capture_response(StatusCode::OK, &HeaderMap::new(), b"ok");
    public.finish_capture(&fixture.state).await;
    let path = fixture
        .state
        .logger
        .reader(false)
        .request_log(&public.request_id.to_string())
        .unwrap();
    let log = std::fs::read_to_string(path).unwrap();
    assert!(log.contains("[DECOMPRESSED REQUEST BODY TRUNCATED]"));
    assert!(log.contains("Content-Encoding: gzip"));
}
async fn json_body(response: axum::response::Response) -> Value {
    assert_eq!(response.status(), StatusCode::OK);
    serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap()
}
fn decoded(value: &Value, key: &str) -> Value {
    serde_json::from_slice(&STANDARD.decode(value[key].as_str().unwrap()).unwrap()).unwrap()
}

#[tokio::test]
async fn frontend_exclusive_selection_overrides_native_keys_by_priority_and_id() {
    let flags = "\"frontend_auth_provider_exclusive\":true,";
    let lower = Fixture::with_auth_priority("low", flags, 1).await;
    let later = Fixture::with_auth_priority("z-last", flags, 2).await;
    let mut selected = Fixture::with_auth_priority("a-first", flags, 2).await;
    let ordinary = Fixture::with_auth_priority("ordinary", "", 100).await;
    *selected.state.plugins.write().unwrap() = Arc::from([
        lower.adapter.clone(),
        later.adapter.clone(),
        ordinary.adapter.clone(),
        selected.adapter.clone(),
    ]);
    let public = oxyproxy_api::http::public::request::read_request(
        &selected.state,
        Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("authorization", "Bearer config-secret")
            .header("x-frontend-token", "front-secret")
            .header("X-Frontend-Token", "second-front-token")
            .body(Body::from(r#"{"model":"public"}"#))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        public.access.provider.as_ref(),
        "plugin:a-first:public-text"
    );
    assert_eq!(public.access.principal.as_ref(), "frontend-user");
    assert_eq!(public.access.metadata["tenant"], "fixture-tenant");
    let event = selected.event("frontend").await;
    assert_eq!(event.request["Path"], "/v1/chat/completions");
    assert_eq!(event.request["Query"], Value::Null);
    assert_eq!(
        event.request["Headers"],
        json!({
            "Authorization": ["Bearer config-secret"],
            "X-Frontend-Token": ["front-secret", "second-front-token"],
        })
    );
    for plugin in [&selected.adapter, &later.adapter, &lower.adapter] {
        plugin.native.shutdown();
    }
    let public = oxyproxy_api::http::public::request::read_request(
        &selected.state,
        Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("authorization", "Bearer config-secret")
            .body(Body::from("{}"))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(public.access.provider.as_ref(), "config-inline");
    assert_eq!(public.access.principal.as_ref(), "config-secret");
}

#[tokio::test]
async fn frontend_priority_plugins_and_native_keys_keep_their_own_identity() {
    let lower = Fixture::with_auth_priority("low", "", 1).await;
    let mut selected = Fixture::with_auth_priority("high", "", 2).await;
    *selected.state.plugins.write().unwrap() =
        Arc::from([lower.adapter.clone(), selected.adapter.clone()]);
    for (token, provider, principal, metadata) in [
        (
            "config-secret",
            "config-inline",
            "config-secret",
            ("source", "authorization"),
        ),
        (
            "front-secret",
            "plugin:high:public-text",
            "frontend-user",
            ("tenant", "fixture-tenant"),
        ),
    ] {
        let public = oxyproxy_api::http::public::request::read_request(
            &selected.state,
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(public.access.provider.as_ref(), provider);
        assert_eq!(public.access.principal.as_ref(), principal);
        assert_eq!(public.access.metadata[metadata.0], metadata.1);
    }
    assert_eq!(selected.event("frontend").await.request["Method"], "POST");
}

#[tokio::test]
async fn frontend_auth_resolves_the_current_provider_identity() {
    let fixture = Fixture::new().await;
    let mut config = fixture.state.config.read().unwrap().as_ref().clone();
    config.value["api-keys"] = json!([]);
    *fixture.state.config.write().unwrap() = Arc::new(config);
    for mode in ["empty", "error", "current"] {
        fixture
            .adapter
            .native
            .rpc::<Value>(
                CancellationToken::new(),
                "fixture.identifier_failure",
                &json!({"mode":mode}),
            )
            .await
            .unwrap();
        let identifier = fixture
            .adapter
            .native
            .rpc::<Value>(
                CancellationToken::new(),
                "frontend_auth.identifier",
                &json!({}),
            )
            .await;
        if mode == "empty" {
            assert_eq!(identifier.unwrap(), json!({"identifier":""}));
        } else if mode == "error" {
            assert!(identifier.is_err());
        } else {
            assert_eq!(identifier.unwrap(), json!({"identifier":"current"}));
        }
        for authorized in [false, true] {
            let mut request = Request::builder().uri("/v1/models");
            if authorized {
                request = request.header("authorization", "Bearer front-secret");
            }
            let result = oxyproxy_api::http::public::request::read_request(
                &fixture.state,
                request.body(Body::empty()).unwrap(),
            )
            .await;
            if authorized && mode == "current" {
                let public = result.unwrap();
                assert_eq!(
                    public.access.provider.as_ref(),
                    "plugin:public-text:current"
                );
                assert_eq!(public.access.principal.as_ref(), "frontend-user");
            } else {
                let error = result.err().unwrap();
                assert_eq!(error.status, StatusCode::UNAUTHORIZED);
                assert_eq!(error.message, "Missing API key");
            }
        }
    }
}

#[tokio::test]
async fn config_auth_keeps_the_first_decoded_non_utf8_query_credential() {
    let fixture = Fixture::new().await;
    *fixture.state.plugins.write().unwrap() = Arc::from([]);
    let mut config = fixture.state.config.read().unwrap().as_ref().clone();
    config.value["api-keys"] = json!(["config-secret", "�"]);
    *fixture.state.config.write().unwrap() = Arc::new(config);
    for (query, principal) in [
        ("key=%FF&key=config-secret", None),
        ("key=%FF", None),
        ("auth_token=%FF&auth_token=config-secret", None),
        ("key=%GG&key=config-secret", Some("config-secret")),
        ("key=%FF&auth_token=config-secret", Some("config-secret")),
        ("key=%EF%BF%BD", Some("�")),
    ] {
        let result = oxyproxy_api::http::public::request::read_request(
            &fixture.state,
            Request::builder()
                .uri(format!("/v1/models?{query}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        if let Some(principal) = principal {
            assert_eq!(result.unwrap().access.principal.as_ref(), principal);
        } else {
            let error = result.err().unwrap();
            assert_eq!(error.status, StatusCode::UNAUTHORIZED, "{query}");
            assert_eq!(error.message, "Invalid API key", "{query}");
        }
    }
}

#[tokio::test]
async fn frontend_priority_reload_rejection_keeps_the_accepted_registration() {
    let flags = "\"frontend_auth_provider_exclusive\":true,";
    let high = Fixture::with_auth("high", flags).await;
    let low = Fixture::with_auth("low", flags).await;
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    for (id, fixture) in [("high", &high), ("low", &low)] {
        std::fs::copy(
            fixture
                ._directory
                .path()
                .join(format!("fixture.{}", std::env::consts::DLL_EXTENSION)),
            plugins.join(format!("{id}-v1.0.0.{}", std::env::consts::DLL_EXTENSION)),
        )
        .unwrap();
    }
    let mut document = json!({
        "port":0, "auth-dir":root.path().join("auth"),
        "plugins":{"enabled":true,"dir":plugins,"configs":{
            "high":{"enabled":true,"priority":10},
            "low":{"enabled":true,"priority":5},
        }},
    });
    let bytes = serde_json::to_vec(&document).unwrap();
    let path = root.path().join("config.yaml");
    std::fs::write(&path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir: root.path().join("auth"),
            config_path: path.clone(),
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(root.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let state = Arc::new(PublicState {
        coordinator: app.coordinator.clone(),
        logger: app.logger.clone(),
        config: app.config.clone(),
        catalogs: app.catalogs.clone(),
        home: app.home.clone(),
        plugins: app.plugins.clone(),
    });
    for reload in [false, true] {
        if reload {
            document["plugins"]["configs"]["low"]["priority"] = json!(20);
            std::fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
            app.reload().await.unwrap();
            assert_eq!(
                app.config.read().unwrap().value["plugins"]["configs"]["low"]["priority"],
                20
            );
        }
        let public = oxyproxy_api::http::public::request::read_request(
            &state,
            Request::builder()
                .uri("/v1/models")
                .header("authorization", "Bearer front-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(public.access.provider.as_ref(), "plugin:high:public-text");
    }
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn frontend_omit_body_authenticates_before_the_upload_finishes() {
    for flag in [
        "frontend_auth_provider_omit_body",
        "frontend_auth_omit_body",
    ] {
        let mut fixture = Fixture::with_auth("omit", &format!("\"{flag}\":true,")).await;
        let (sender, receiver) = mpsc::channel::<Result<Bytes, std::io::Error>>(1);
        let stream = futures_util::stream::unfold(receiver, |mut receiver| async {
            receiver.recv().await.map(|chunk| (chunk, receiver))
        });
        let state = fixture.state.clone();
        let request = Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("authorization", "Bearer front-secret")
            .body(Body::from_stream(stream))
            .unwrap();
        let task = tokio::spawn(async move {
            oxyproxy_api::http::public::request::read_request(&state, request)
                .await
                .unwrap()
        });
        let event = fixture.event("frontend").await;
        assert_eq!(event.request["Body"], Value::Null);
        assert_eq!(event.request["DecodedBody"], Value::Null);
        sender.send(Ok(Bytes::from_static(b"{}"))).await.unwrap();
        drop(sender);
        let public = task.await.unwrap();
        assert_eq!(public.body, "{}");
        assert_eq!(public.access.principal.as_ref(), "frontend-user");
    }
}

#[tokio::test]
async fn frontend_decoded_body_matches_each_handlers_body_branch() {
    let mut fixture = Fixture::new().await;
    let raw = br#"{"model":"public"}"#;
    let compressed = zstd::stream::encode_all(raw.as_slice(), 1).unwrap();
    for (method, path, content_type, decodes) in [
        ("POST", "/v1/chat/completions", "application/json", true),
        (
            "POST",
            "/backend-api/codex/responses/compact",
            "application/json",
            true,
        ),
        (
            "POST",
            "/v1/images/edits",
            "application/json; charset=utf-8",
            true,
        ),
        ("POST", "/openai/v1/videos", "application/json", true),
        ("GET", "/v1/responses", "application/json", false),
        (
            "POST",
            "/v1beta/models/public:generateContent",
            "application/json",
            false,
        ),
        (
            "POST",
            "/v1/images/edits",
            "multipart/form-data; boundary=fixture",
            false,
        ),
        (
            "POST",
            "/openai/v1/videos",
            "application/x-www-form-urlencoded",
            false,
        ),
    ] {
        let public = oxyproxy_api::http::public::request::read_request(
            &fixture.state,
            Request::builder()
                .method(method)
                .uri(path)
                .header("authorization", "Bearer front-secret")
                .header("content-type", content_type)
                .header("content-encoding", "zstd")
                .body(Body::from(compressed.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
        let event = fixture.event("frontend").await;
        assert_eq!(
            STANDARD
                .decode(event.request["Body"].as_str().unwrap())
                .unwrap(),
            compressed
        );
        if decodes {
            assert_eq!(
                STANDARD
                    .decode(event.request["DecodedBody"].as_str().unwrap())
                    .unwrap(),
                raw
            );
            assert_eq!(public.body.as_ref(), raw);
        } else {
            assert_eq!(event.request["DecodedBody"], Value::Null);
            assert_eq!(public.body.as_ref(), compressed.as_slice());
        }
    }
}

#[tokio::test]
async fn frontend_auth_keeps_raw_fallback_and_raw_form_requests() {
    let mut fixture = Fixture::new().await;
    for (path, content_type, encoding, raw) in [
        (
            "/v1/chat/completions",
            "application/json",
            "gzip",
            "{\"model\":\"public\"}",
        ),
        (
            "/v1/chat/completions",
            "application/json",
            "unknown",
            "{\"model\":\"public\"}",
        ),
        (
            "/openai/v1/videos",
            "application/x-www-form-urlencoded",
            "gzip",
            "model=public&prompt=hello",
        ),
        (
            "/v1beta/models/public:generateContent",
            "application/json",
            "gzip",
            "{\"contents\":[]}",
        ),
    ] {
        let public = oxyproxy_api::http::public::request::read_request(
            &fixture.state,
            Request::builder()
                .method("POST")
                .uri(path)
                .header("authorization", "Bearer front-secret")
                .header("content-type", content_type)
                .header("content-encoding", encoding)
                .body(Body::from(raw))
                .unwrap(),
        )
        .await
        .unwrap();
        let event = fixture.event("frontend").await;
        assert_eq!(
            STANDARD
                .decode(event.request["Body"].as_str().unwrap())
                .unwrap(),
            raw.as_bytes()
        );
        assert_eq!(event.request["DecodedBody"], Value::Null);
        assert_eq!(public.body, raw);
        assert_eq!(public.access.principal.as_ref(), "frontend-user");
    }
    let mut config = fixture.state.config.read().unwrap().as_ref().clone();
    config.value["disable-image-generation"] = json!("all");
    *fixture.state.config.write().unwrap() = Arc::new(config);
    let raw = "image handler never decodes this";
    let public = oxyproxy_api::http::public::request::read_request(
        &fixture.state,
        Request::builder()
            .method("POST")
            .uri("/v1/images/generations")
            .header("authorization", "Bearer front-secret")
            .header("content-encoding", "gzip")
            .body(Body::from(raw))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        fixture.event("frontend").await.request["DecodedBody"],
        Value::Null
    );
    assert_eq!(public.body, raw);
}

#[tokio::test]
async fn relay_frontend_auth_receives_original_handshake_body() {
    use oxyproxy_api::http::legacy::{ManagementAuth, ManagementAuthConfig};
    use oxyproxy_api::runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    };
    for omit in [false, true] {
        let flags = if omit {
            "\"frontend_auth_provider_exclusive\":true,\"frontend_auth_provider_omit_body\":true,"
        } else {
            "\"frontend_auth_provider_exclusive\":true,"
        };
        let mut fixture = Fixture::with_auth("relay-exclusive", flags).await;
        let root = fixture._directory.path();
        let config_path = root.join("relay-config.yaml");
        let auth_dir = root.join("auth");
        let config = serde_json::to_vec(
            &json!({"port":8317,"auth-dir":auth_dir,"ws-auth":true,"api-keys":["config-secret"]}),
        )
        .unwrap();
        std::fs::write(&config_path, &config).unwrap();
        let app = Application::open(
            Config::parse_yaml(&config).unwrap(),
            BackendConfig::Local {
                auth_dir,
                config_path,
            },
            ApplicationOptions {
                local_model: true,
                watch_interval: Duration::from_secs(3600),
                log_directory: Some(root.join("logs")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        *app.plugins.write().unwrap() = Arc::from([fixture.adapter.clone()]);
        let redis = Arc::new(RedisOutput::new(
            app.config.clone(),
            ManagementAuth::new(ManagementAuthConfig::default()),
            UsageOutput::default(),
        ));
        let router = oxyproxy_api::runtime::http::router(app.clone(), redis, None, None)
            .await
            .unwrap();
        let router = oxyproxy_api::runtime::http::finish_router(router, app.config.clone(), false);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let server_stop = stop.clone();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(server_stop.cancelled_owned())
            .await
            .unwrap();
        });
        let raw = br#"{"handshake":"original"}"#;
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("GET /v1/ws?channel=body-fixture HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer config-secret\r\nX-Frontend-Token: front-secret\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nContent-Length: {}\r\n\r\n", raw.len() + if omit { 100 } else { 0 }).as_bytes()).await.unwrap();
        socket.write_all(raw).await.unwrap();
        use tokio::io::AsyncReadExt;
        let response = tokio::time::timeout(Duration::from_secs(5), async {
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(socket.read_u8().await.unwrap());
            }
            String::from_utf8(headers).unwrap()
        })
        .await
        .unwrap();
        assert!(response.starts_with("HTTP/1.1 101 "), "{response}");
        let event = fixture.event("frontend").await;
        if omit {
            assert_eq!(event.request["Body"], Value::Null);
            assert_eq!(event.request["DecodedBody"], Value::Null);
        } else {
            assert_eq!(
                STANDARD
                    .decode(event.request["Body"].as_str().unwrap())
                    .unwrap(),
                raw
            );
        }
        assert_eq!(event.request["Method"], "GET");
        assert_eq!(event.request["Query"]["channel"], json!(["body-fixture"]));
        app.shutdown().await.unwrap();
        drop(socket);
        stop.cancel();
        server.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_models_details_and_claude_catalog_share_config_authentication() {
    let mut fixture = Fixture::new().await;
    let auth = [
        ("authorization", "Bearer unrecognized"),
        ("x-api-key", "config-secret"),
    ];
    let catalog = json_body(fixture.call_headers("/v1/models", Value::Null, &auth).await).await;
    assert_eq!(
        catalog["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "claude-native",
            "gemini-2.5-flash",
            "hidden",
            "outsider",
            "public"
        ]
    );
    let detail = json_body(
        fixture
            .call_headers("/v1/models/public", Value::Null, &auth)
            .await,
    )
    .await;
    assert_eq!(
        detail,
        json!({"id":"public","object":"model","created":123,"owned_by":"fixture"})
    );
    let catalog = json_body(
        fixture
            .call_headers(
                "/v1/models",
                Value::Null,
                &[
                    ("x-api-key", "config-secret"),
                    ("user-agent", "claude-cli/2.0"),
                ],
            )
            .await,
    )
    .await;
    assert_eq!(catalog["first_id"], "claude-native");
    assert!(
        catalog["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["id"] == "claude-fable-5-dd-cilbup")
    );
    while fixture.events.try_recv().is_ok() {}
    let gemini = json_body(
        fixture
            .call_headers("/v1beta/models/public", Value::Null, &auth)
            .await,
    )
    .await;
    assert_eq!(gemini["name"], "models/public");
    let muse = oxyproxy_api::http::public::auxiliary::routes(
        fixture.state.clone(),
        oxyproxy_api::runtime::tunnel::Hub::new(),
    )
    .oneshot(
        Request::builder()
            .uri("/muse-code/models")
            .header("authorization", "Bearer config-secret")
            .body(Body::empty())
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(muse.status(), StatusCode::OK);
    assert!(json_body(muse).await.is_object());
    for name in ["models", "complete"] {
        loop {
            let event = tokio::time::timeout(Duration::from_secs(3), fixture.events.recv())
                .await
                .unwrap()
                .unwrap();
            if matches!(event.name.as_str(), "models" | "complete") {
                assert_eq!(event.name, name);
                assert_eq!(event.request["SourceFormat"], "openai");
                break;
            }
        }
    }
    let response = fixture
        .call_headers(
            "/v1/chat/completions",
            json!({"model":"public","messages":[{"role":"user","content":"hello"}]}),
            &auth,
        )
        .await;
    assert_eq!(
        json_body(response).await["choices"][0]["message"]["content"],
        "ok"
    );
    let event = fixture.event("execute").await;
    assert_eq!(event.request["AuthID"], "c1");
    let context = event.context.unwrap();
    assert!(context.scope.providers.is_none() && context.scope.credentials.is_none());
    assert_eq!(context.access.principal.as_ref(), "config-secret");
    assert_eq!(context.access.provider.as_ref(), "config-inline");
    assert!(context.access.is_native_key);
    assert_eq!(
        context.client_key_hash,
        Some(Sha256::digest(b"config-secret").into())
    );
    fixture.state.coordinator.tasks.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completions_convert_before_execution_and_capture_original_identity() {
    let mut fixture = Fixture::new().await;
    let input = json!({"model":"public","prompt":["hello","world"],"logprobs":2,"stream":false});
    let response = fixture.call("/v1/completions", input.clone()).await;
    assert_eq!(response.headers().get_all("x-fixture").iter().count(), 2);
    let output = json_body(response).await;
    assert_eq!(output["object"], "text_completion");
    assert_eq!(output["choices"][0]["text"], "ok");
    let event = fixture.event("execute").await;
    assert_eq!(
        decoded(&event.request, "Payload")["messages"][0]["content"],
        "hello\nworld"
    );
    assert_eq!(decoded(&event.request, "OriginalRequest"), input);
    assert_eq!(event.request["Headers"].get("authorization"), None);
    let context = event.context.unwrap();
    assert!(uuid::Uuid::parse_str(&context.request_id.to_string()).is_ok());
    assert_eq!(
        context.client_key_hash,
        Some(Sha256::digest(b"config-secret").into())
    );
    fixture.event("complete").await;
    fixture.state.coordinator.tasks.join().await.unwrap();
    let logs = std::fs::read_dir(fixture._directory.path().join("logs"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(logs.len(), 1);
    assert!(
        std::fs::read_to_string(&logs[0])
            .unwrap()
            .contains("text_completion")
    );
    let input = json!({"model":"public","messages":[{"role":"user","content":"original"}]});
    json_body(
        fixture
            .call_headers(
                "/v1/chat/completions?key=query-secret&auth_token=token&safe=yes",
                input.clone(),
                &[
                    ("authorization", "Bearer config-secret"),
                    ("x-rewrite", "yes"),
                    ("x-cpa-trace-id", "client-trace"),
                    ("cookie", "secret-cookie"),
                ],
            )
            .await,
    )
    .await;
    let event = fixture.event("execute").await;
    assert_eq!(decoded(&event.request, "OriginalRequest"), input);
    assert_eq!(
        decoded(&event.request, "Payload")["messages"][0]["content"],
        "modified"
    );
    assert_eq!(event.request["Query"], json!({"safe":["yes"]}));
    let context = event.context.unwrap();
    assert_eq!(context.trace_id.as_ref(), context.request_id.to_string());
    let response = fixture
        .call_headers(
            "/v1/chat/completions",
            json!({"model":"public","input":"Responses input","instructions":"Be concise"}),
            &[("x-frontend-token", "front-secret")],
        )
        .await;
    assert_eq!(
        json_body(response).await["choices"][0]["message"]["content"],
        "ok"
    );
    let event = fixture.event("execute").await;
    assert_eq!(
        decoded(&event.request, "Payload")["messages"][0]["role"],
        "system"
    );
    let context = event.context.unwrap();
    assert_eq!(
        context.client_key_hash,
        Some(Sha256::digest(b"frontend-user").into())
    );
    assert_eq!(
        context.access.provider.as_ref(),
        "plugin:public-text:public-text"
    );
    assert_eq!(context.access.metadata["tenant"], "fixture-tenant");
    fixture.state.coordinator.tasks.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protocol_generations_counts_and_agent_selection_keep_native_models() {
    let mut fixture = Fixture::new().await;
    let claude = json!({"model":"claude-fable-5-dd-cilbup","messages":[{"role":"user","content":"hello"}],"max_tokens":8});
    assert_eq!(
        json_body(fixture.call("/v1/messages", claude.clone()).await).await["type"],
        "message"
    );
    let event = fixture.event("execute").await;
    assert_eq!(event.request["Model"], "public");
    assert_eq!(decoded(&event.request, "OriginalRequest"), claude);
    assert_eq!(decoded(&event.request, "Payload")["model"], "public");
    assert_eq!(
        json_body(
            fixture
                .call("/v1/messages/count_tokens", claude.clone())
                .await
        )
        .await,
        json!({"input_tokens":7})
    );
    let count = fixture.event("count").await;
    assert_eq!(decoded(&count.request, "Payload")["model"], "public");
    assert_eq!(
        json_body(
            fixture
                .call(
                    "/v1beta/models/public:generateContent",
                    json!({"contents":[{"parts":[{"text":"hi"}]}]})
                )
                .await
        )
        .await["candidates"][0]["finishReason"],
        "STOP"
    );
    assert_eq!(
        json_body(
            fixture
                .call("/v1beta/models/public:countTokens", json!({"contents":[]}))
                .await
        )
        .await,
        json!({"totalTokens":7})
    );
    assert_eq!(json_body(fixture.call("/v1/decisions",json!({"model":"public","input":"urgent ticket","questions":[{"name":"urgent"}],"stream":false})).await).await["answers"][0]["probability"],0.96);
    json_body(
        fixture
            .call(
                "/v1beta/interactions",
                json!({"model":"models/public","input":"hi"}),
            )
            .await,
    )
    .await;
    let mut interaction = fixture.event("execute").await;
    while interaction.request["SourceFormat"] != "interactions" {
        interaction = fixture.event("execute").await;
    }
    assert_eq!(interaction.request["Model"], "public");
    assert_eq!(decoded(&interaction.request, "Payload")["model"], "public");
    json_body(
        fixture
            .call(
                "/v1beta/interactions",
                json!({"agent":"deep-research-pro","input":"hi"}),
            )
            .await,
    )
    .await;
    let agent = fixture.event("execute").await;
    assert_eq!(agent.request["Model"], "deep-research-pro");
    assert_eq!(agent.request["AuthProvider"], "gemini-interactions");
    assert_eq!(agent.request["AuthID"], "c4");
    assert_eq!(
        decoded(&agent.request, "Payload")["agent"],
        "deep-research-pro"
    );
    fixture.state.coordinator.tasks.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protocol_streams_deliver_first_frame_before_upstream_completion() {
    let mut fixture = Fixture::new().await;
    for (path, input, first, last) in [
        (
            "/v1/chat/completions",
            json!({"model":"public","messages":[],"stream":true}),
            "data: ",
            "data: [DONE]",
        ),
        (
            "/v1/completions",
            json!({"model":"public","prompt":"hi","stream":true}),
            "text_completion",
            "data: [DONE]",
        ),
        (
            "/v1/messages",
            json!({"model":"public","messages":[],"stream":true}),
            "event: message_start",
            "event: message_stop",
        ),
        (
            "/v1beta/models/public:streamGenerateContent?alt=sse",
            json!({"contents":[]}),
            "data: {",
            "usageMetadata",
        ),
        (
            "/v1beta/models/public:streamGenerateContent?alt=json",
            json!({"contents":[]}),
            "{\"candidates\"",
            "usageMetadata",
        ),
        (
            "/v1beta/interactions",
            json!({"model":"public","input":"hi","stream":true}),
            "event: content.delta",
            "event: interaction.complete",
        ),
    ] {
        let response = fixture.call(path, input).await;
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        let mut body = response.into_body();
        let first_frame = tokio::time::timeout(Duration::from_secs(3), body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert!(
            String::from_utf8_lossy(&first_frame).contains(first),
            "{path}: {}",
            String::from_utf8_lossy(&first_frame)
        );
        let _: Value = fixture
            .adapter
            .native
            .rpc(CancellationToken::new(), "fixture.release", &json!({}))
            .await
            .unwrap();
        let tail = to_bytes(body, 1 << 20).await.unwrap();
        assert!(
            String::from_utf8_lossy(&tail).contains(last),
            "{path}: {}",
            String::from_utf8_lossy(&tail)
        );
        if path == "/v1/chat/completions" || path == "/v1/completions" {
            let wire = [first_frame.as_ref(), tail.as_ref()].concat();
            let wire = std::str::from_utf8(&wire).unwrap();
            assert!(!wire.contains("data: data:"), "{path}: {wire}");
            assert_eq!(wire.matches("data: [DONE]").count(), 1, "{path}: {wire}");
            let chunks: Vec<Value> = wire
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .filter(|data| *data != "[DONE]")
                .map(|data| serde_json::from_str(data).unwrap())
                .collect();
            assert_eq!(chunks.len(), 2, "{path}: {wire}");
            if path == "/v1/completions" {
                assert_eq!(chunks[0]["object"], "text_completion");
                assert_eq!(chunks[0]["choices"][0]["text"], "first");
            } else {
                assert_eq!(chunks[0]["choices"][0]["delta"]["content"], "first");
            }
        }
        fixture.event("complete").await;
    }
    fixture.state.coordinator.tasks.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completions_use_real_loopback_provider_transport_and_wire_body() {
    use axum::response::IntoResponse;

    let mut fixture = Fixture::new().await;
    let (sender, mut received) = mpsc::unbounded_channel();
    let upstream=Router::new().route("/chat/completions",post(move |headers:HeaderMap,axum::Json(body):axum::Json<Value>|{let sender=sender.clone();async move {
        let streaming = body["stream"] == true;
        sender.send((headers,body)).unwrap();
        if streaming {
            ([("content-type", "text/event-stream")], "data: {\"id\":\"wire\",\"model\":\"wire-upstream\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"wire-ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n").into_response()
        } else {
            axum::Json(json!({"id":"wire","model":"wire-upstream","choices":[{"index":0,"message":{"content":"wire-ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}})).into_response()
        }
    }}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let credential = Arc::new(CredentialSnapshot {
        id: "wire".into(),
        provider: "wire-provider".into(),
        proxy_url: "direct".into(),
        status: "active".into(),
        models: Arc::from([Arc::from("wire-model")]),
        metadata: BTreeMap::from([(
            "models".into(),
            json!([{"name":"wire-upstream","alias":"wire-model","force-mapping":true}]),
        )]),
        attributes: BTreeMap::from([
            ("api_key".into(), "upstream-secret".into()),
            ("base_url".into(), base),
        ]),
        ..Default::default()
    });
    fixture
        .state
        .coordinator
        .scheduler
        .register(credential)
        .unwrap();
    fixture.state.coordinator.registry.register(
        "wire".into(),
        "wire-provider".into(),
        Arc::from([Arc::new(ModelInfo {
            id: "wire-model".into(),
            ..Default::default()
        })]),
    );
    fixture.state.coordinator.register_executor(
        "wire-provider".into(),
        Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
            "wire-provider".into(),
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        ))),
    );
    let response = fixture
        .call(
            "/v1/completions",
            json!({"model":"wire-model","prompt":"wire prompt","max_tokens":8}),
        )
        .await;
    assert_eq!(
        response
            .headers()
            .get_all("x-plugin-result")
            .iter()
            .collect::<Vec<_>>(),
        ["first", "second"]
    );
    let response = json_body(response).await;
    assert_eq!(response["choices"][0]["text"], "wire-intercepted");
    let (headers, body) = received.recv().await.unwrap();
    assert_eq!(headers["authorization"], "Bearer upstream-secret");
    assert_eq!(body["model"], "wire-upstream");
    assert_eq!(body["messages"][0]["content"], "wire prompt");
    let hook = fixture.event("wire_after").await;
    assert_eq!(hook.request["Model"], "wire-model");
    assert_eq!(hook.request["RequestedModel"], "wire-model");
    let hook_body: Value = serde_json::from_slice(
        &STANDARD
            .decode(hook.request["Body"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(hook_body["model"], "wire-model");

    let response = fixture.call(
        "/v1/chat/completions",
        json!({"model":"wire-model","messages":[{"role":"user","content":"wire prompt"}],"stream":true}),
    ).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains(r#""model":"wire-model""#));
    let (_, request) = received.recv().await.unwrap();
    assert_eq!(request["model"], "wire-upstream");
    let hook = fixture.event("wire_stream_after").await;
    assert_eq!(hook.request["Model"], "wire-model");
    let hook_body = STANDARD
        .decode(hook.request["Body"].as_str().unwrap())
        .unwrap();
    assert!(String::from_utf8_lossy(&hook_body).contains(r#""model":"wire-model""#));
    fixture.state.coordinator.tasks.join().await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn home_models_are_authoritative_and_preserve_inbound_access_arguments() {
    let fixture = Fixture::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let stop = CancellationToken::new();
    let peer_stop = stop.clone();
    let (sender, mut requests) = mpsc::unbounded_channel();
    let peer = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let accepted = tokio::select! {_ = peer_stop.cancelled()=>break,value=listener.accept()=>value.unwrap()};
            let stop = peer_stop.clone();
            let sender = sender.clone();
            connections.spawn(async move {
                let mut connection=Connection::new(accepted.0);
                loop {
                    let frame=tokio::select!{_ = stop.cancelled()=>break,result=connection.receive()=>match result{Ok(v)=>v,Err(_)=>break}};
                    let Frame::Array(Some(parts))=frame else{panic!("expected command")};
                    let parts:Vec<Bytes>=parts.into_iter().map(|v|v.bytes().unwrap().unwrap()).collect();
                    let response=match parts[0].as_ref() {
                        b"PING"=>Bytes::from_static(b"+PONG\r\n"),
                        b"SUBSCRIBE"=>Bytes::from_static(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n"),
                        b"GET"=>{
                            let body=if parts[1].as_ref()==b"config"{Bytes::from_static(b"home-scheduler-protocol: 2\n")}else{
                                sender.send(serde_json::from_slice::<Value>(&parts[1]).unwrap()).unwrap();
                                Bytes::from_static(br#"{"codex":[{"id":"home-model","name":"gpt-5.5","display_name":"Home model","context_length":4096,"max_context_length":128000,"supportedInputModalities":[],"thinking":null}],"a-provider":[]}"#)
                            };
                            Bytes::from([format!("${}\r\n",body.len()).as_bytes(),body.as_ref(),b"\r\n"].concat())
                        },
                        b"RPOP"=>{
                            let request: Value = serde_json::from_slice(&parts[1]).unwrap();
                            sender.send(request).unwrap();
                            let body = br#"{"error":{"type":"user_credits_insufficient","message":"insufficient user credits"}}"#;
                            Bytes::from([format!("${}\r\n",body.len()).as_bytes(),body.as_ref(),b"\r\n"].concat())
                        },
                        _=>Bytes::from_static(b":1\r\n"),
                    };
                    if connection.stream.write_all(&response).await.is_err(){break;}
                }
            });
        }
        while connections.join_next().await.is_some() {}
    });
    let client = HomeClient::new(
        HomeConfig::new(authority),
        Arc::new(Transport::new(Default::default()).unwrap()),
    );
    let runtime = Arc::new(HomeRuntime::new(client.clone()));
    let mut ready = runtime.subscribe();
    let cancel = CancellationToken::new();
    let running = tokio::spawn({
        let runtime = runtime.clone();
        let cancel = cancel.clone();
        async move {
            runtime
                .run(cancel, |_, _| async { Ok(()) }, |_, _| async { Ok(()) })
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while ready.borrow().is_none() {
            ready.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    fixture.state.coordinator.set_home(
        client.clone(),
        oxyproxy_api::home::release::ReleaseFlusher::new(
            client.clone(),
            Duration::from_millis(10),
            Duration::from_secs(1),
        ),
    );
    fixture.state.logger.set_home(Some(client.clone()));
    let state = Arc::new(PublicState {
        coordinator: fixture.state.coordinator.clone(),
        logger: fixture.state.logger.clone(),
        config: fixture.state.config.clone(),
        catalogs: fixture.state.catalogs.clone(),
        home: Some(runtime),
        plugins: fixture.state.plugins.clone(),
    });
    let config = Arc::new(Config::parse_yaml(b"api-keys: [config-secret]\noauth-settings:\n  codex:\n    - name: gpt-5.5\n      max-context-length: 600000\n" ).unwrap());
    fixture.state.coordinator.set_config(config.clone());
    *fixture.state.config.write().unwrap() = config;
    let app = routes(state.clone()).merge(oxyproxy_api::http::public::auxiliary::routes(
        state.clone(),
        oxyproxy_api::runtime::tunnel::Hub::new(),
    ));
    for path in [
        "/v1/models?key=query-key&key=second&custom=kept",
        "/v1beta/models/home-model?key=query-key&key=second&custom=kept",
        "/v1/models?client_version=cpa&key=query-key&key=second&custom=kept",
        "/muse-code/models?key=query-key&key=second&custom=kept",
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(path)
                    .header("authorization", "Bearer home-secret")
                    .header("x-original", "preserved")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let value = json_body(response).await;
        if path.contains("client_version") {
            assert_eq!(value["models"][0]["slug"], "home-model");
            assert_eq!(value["models"][0]["context_window"], 600000);
        } else if path.starts_with("/muse-code/") {
            assert_eq!(value["data"][0]["id"], "home-model");
            let metadata = &value["data"][0]["metadata"]["muse-code"];
            assert_eq!(metadata["limit"]["context"], 600000);
            assert_eq!(metadata["attachment"], false);
            assert_eq!(metadata["reasoning"], false);
        } else if path.starts_with("/v1/models") {
            assert_eq!(value["data"], json!([{"id":"home-model","object":"model"}]))
        } else {
            assert_eq!(value["name"], "models/home-model");
        }
        let observed = requests.recv().await.unwrap();
        assert_eq!(observed["headers"]["authorization"], "Bearer home-secret");
        assert_eq!(observed["headers"]["x-original"], "preserved");
        assert_eq!(observed["query"]["key"], "query-key, second");
        assert_eq!(observed["query"]["custom"], "kept");
    }
    for (query, headers, forwarded, secret) in [
        (
            "key=query-key",
            vec![
                ("authorization", "Bearer home-secret"),
                ("x-goog-api-key", "google"),
                ("x-api-key", "api"),
            ],
            json!({"authorization":"Bearer home-secret","x-goog-api-key":"google","x-api-key":"api"}),
            "11:home-secret6:google3:api",
        ),
        (
            "key=query-key",
            vec![("authorization", "bEaReR   home-secret  ")],
            json!({"authorization":"bEaReR   home-secret"}),
            "11:home-secret",
        ),
        (
            "key=query-key&key=second",
            vec![],
            json!({"x-goog-api-key":"query-key"}),
            "9:query-key",
        ),
        (
            "key=query-key",
            vec![("x-api-key", ""), ("x-api-key", "second")],
            json!({"x-api-key":", second", "x-goog-api-key":"query-key"}),
            "9:query-key",
        ),
        (
            "key=%20&auth_token=token-key",
            vec![("authorization", "")],
            json!({"authorization":"","x-goog-api-key":"token-key"}),
            "9:token-key",
        ),
        (
            "key=query-key",
            vec![("authorization", "Basic opaque")],
            json!({"authorization":"Basic opaque"}),
            "12:Basic opaque",
        ),
        (
            "key=query-key",
            vec![("authorization", "   ")],
            json!({"authorization":""}),
            "",
        ),
        (
            "",
            vec![("x-api-key", "first"), ("x-api-key", "second")],
            json!({"x-api-key":"first, second"}),
            "5:first",
        ),
    ] {
        let mut request = Request::builder()
            .method("POST")
            .uri(format!("/v1/chat/completions?{query}"));
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let public = oxyproxy_api::http::public::request::read_request(
            &state,
            request.body(Body::from("{}")).unwrap(),
        )
        .await
        .unwrap();
        let expected = oxyproxy_api::scheduler::caller_scope(secret);
        let context = public.context("home-model", "/v1/chat/completions", "openai", "openai");
        assert_eq!(context.caller_scope.as_ref(), expected);
        let execution = public.execution(
            "home-model",
            Bytes::from_static(b"{}"),
            "openai",
            "openai",
            false,
            "generate",
        );
        assert_eq!(execution.metadata["home_dispatch_headers"], forwarded);
    }
    for (source_format, user_agent, expected) in [
        ("openai", "Codex Desktop/0.146", "Codex Desktop/0.146"),
        ("openai-image", "fixture-client/1", "codex_cli_rs"),
        (" OpenAI-Image ", "fixture-client/1", "codex_cli_rs"),
        ("openai-image", "codex-tui/0.154", "codex-tui/0.154"),
    ] {
        let public = oxyproxy_api::http::public::request::read_request(
            &state,
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("user-agent", user_agent)
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
        let execution = public.execution(
            "home-model",
            Bytes::from_static(b"{}"),
            source_format,
            "openai",
            false,
            "generate",
        );
        assert_eq!(
            execution.metadata["home_dispatch_headers"]["user-agent"],
            expected
        );
    }
    let response = app
        .oneshot(
            Request::post("/v1/chat/completions")
                .header("authorization", "Bearer home-secret")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"model":"home-model","messages":[{"role":"user","content":"hello"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYMENT_REQUIRED);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!(body["error"]["code"], "user_credits_insufficient");
    assert_eq!(body["error"]["message"], "insufficient user credits");
    let dispatch = requests.recv().await.unwrap();
    assert_eq!(dispatch["headers"]["authorization"], "Bearer home-secret");
    fixture.state.coordinator.clear_home();
    fixture.state.coordinator.tasks.shutdown().await.unwrap();
    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(3), running)
        .await
        .unwrap()
        .unwrap();
    client.close();
    stop.cancel();
    peer.await.unwrap();
}

#[tokio::test]
async fn configured_ticks_commit_before_native_headers_and_capture_terminal_projection_once() {
    for (path, input, tick, terminal, encoding) in [
        (
            "/v1/chat/completions",
            json!({"model":"public","messages":[],"stream":true}),
            ": keep-alive\n\n",
            "\ndata: ",
            "identity",
        ),
        (
            "/v1/completions",
            json!({"model":"public","prompt":"hi","stream":true}),
            ": keep-alive\n\n",
            "\ndata: ",
            "identity",
        ),
        (
            "/v1/messages",
            json!({"model":"public","messages":[],"stream":true}),
            ": keep-alive\n\n",
            "event: error\ndata: ",
            "identity",
        ),
        (
            "/v1beta/models/public:streamGenerateContent?alt=sse",
            json!({"contents":[]}),
            "\n\n",
            "{\"error\":{\"code\":502",
            "identity",
        ),
        (
            "/v1beta/interactions",
            json!({"model":"public","input":"hi","stream":true}),
            "\n\n",
            "event: error\ndata: ",
            "identity",
        ),
        (
            "/v1/chat/completions",
            json!({"model":"public","messages":[]}),
            "\n",
            "{\"error\":",
            "identity",
        ),
        (
            "/v1/messages",
            json!({"model":"public","messages":[]}),
            "\n",
            "{\"type\":\"error\"",
            "identity",
        ),
        (
            "/v1beta/models/public:generateContent",
            json!({"contents":[]}),
            "\n",
            "{\"error\":",
            "identity",
        ),
        (
            "/v1beta/interactions",
            json!({"model":"public","input":"hi"}),
            "\n",
            "{\"error\":",
            "identity",
        ),
        (
            "/v1/chat/completions",
            json!({"model":"public","messages":[]}),
            "\n",
            "{\"error\":",
            "gzip",
        ),
        (
            "/v1/chat/completions",
            json!({"model":"public","messages":[]}),
            "\n",
            "{\"error\":",
            "zstd",
        ),
    ] {
        let mut fixture = Fixture::new().await;
        *fixture.state.config.write().unwrap() = Arc::new(Config::parse_yaml(b"requests:\n  streaming: {keepalive-seconds: 1, send-keepalive-before-ft: true}\n  nonstream-keepalive-interval: 1\napi-keys: [config-secret]\n").unwrap());
        let _: Value = fixture
            .adapter
            .native
            .rpc(
                CancellationToken::new(),
                "fixture.hold",
                &json!({"fail":true}),
            )
            .await
            .unwrap();
        let app = oxyproxy_api::runtime::http::finish_router(
            routes(fixture.state.clone()),
            fixture.state.config.clone(),
            false,
        );
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("authorization", "Bearer config-secret")
            .header("content-type", "application/json")
            .header("accept-encoding", encoding)
            .body(Body::from(input.to_string()))
            .unwrap();
        let response = tokio::spawn(async move { app.oneshot(request).await.unwrap() });
        fixture.event("gated").await;
        assert!(
            !response.is_finished(),
            "{path} committed before its first tick"
        );
        tokio::time::pause();
        // Tokio rounds timer deadlines to milliseconds; cross the boundary before waiting on native code.
        tokio::time::advance(Duration::from_millis(1001)).await;
        let response = response.await.unwrap();
        if response.status() != StatusCode::OK {
            let status = response.status();
            let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
            panic!(
                "{path}: unexpected HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            );
        }
        assert_eq!(
            response.headers()["content-type"],
            if input["stream"] == true || path.contains("streamGenerateContent") {
                "text/event-stream"
            } else {
                "application/json"
            }
        );
        assert_eq!(response.headers().get("content-encoding"), None);
        let mut body = response.into_body();
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            tick,
            "{path}"
        );
        tokio::time::resume();
        let _: Value = fixture
            .adapter
            .native
            .rpc(CancellationToken::new(), "fixture.unblock", &json!({}))
            .await
            .unwrap();
        let tail = to_bytes(body, 1 << 20).await.unwrap();
        assert!(
            String::from_utf8_lossy(&tail).starts_with(terminal),
            "{path}: {}",
            String::from_utf8_lossy(&tail)
        );
        assert!(String::from_utf8_lossy(&tail).contains("gated upstream failed"));
        let completion = fixture.event("complete").await;
        assert_eq!(completion.request["Outcome"], "failed", "{path}");
        assert_eq!(completion.request["StatusCode"], 502, "{path}");
        fixture.state.coordinator.tasks.join().await.unwrap();
        let logs: Vec<_> = std::fs::read_dir(fixture._directory.path().join("logs"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        let last = logs.iter().find(|path| {
            std::fs::read_to_string(path)
                .unwrap()
                .split("=== RESPONSE ===")
                .nth(1)
                .is_some_and(|section| {
                    section.contains(&format!("Body:\n{tick}{}", String::from_utf8_lossy(&tail)))
                })
        });
        assert!(
            last.is_some(),
            "downstream tick and projected error must be captured together once"
        );
        assert_eq!(logs.len(), 1, "one permanent request log: {path}");
    }
}

#[tokio::test]
async fn versioned_catalog_matches_pinned_route_and_header_query_precedence() {
    let fixture = Fixture::new().await;
    let golden: Value =
        serde_json::from_slice(include_bytes!("fixtures/compat/public_text/catalog.json")).unwrap();
    for credential in ["c1", "c2", "c3", "c4"] {
        fixture.state.coordinator.registry.unregister(credential);
    }
    let models: Vec<Arc<ModelInfo>> = golden["input"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| Arc::new(serde_json::from_value(value.clone()).unwrap()))
        .collect();
    fixture.state.coordinator.registry.register(
        "catalog".into(),
        "openai-compatibility".into(),
        models.clone().into(),
    );
    fixture
        .state
        .coordinator
        .scheduler
        .register(Arc::new(CredentialSnapshot {
            id: "catalog".into(),
            provider: "openai-compatibility".into(),
            models: models.iter().map(|model| model.id.clone()).collect(),
            ..Default::default()
        }))
        .unwrap();
    for case in golden["cases"].as_array().unwrap() {
        let path = format!(
            "/v1/models?client_version={}",
            case["version"].as_str().unwrap()
        );
        let response = fixture
            .call_headers(
                &path,
                Value::Null,
                &[
                    ("authorization", "Bearer config-secret"),
                    ("anthropic-version", "2023-06-01"),
                ],
            )
            .await;
        assert_eq!(
            response.status().as_u16(),
            case["status"].as_u64().unwrap() as u16
        );
        assert_eq!(
            response.headers()["content-type"],
            case["content_type"].as_str().unwrap()
        );
        let actual = json_body(response).await;
        let expected = &case["body"];
        assert_eq!(
            actual["models"].as_array().unwrap().len(),
            expected["models"].as_array().unwrap().len()
        );
        for (actual, expected) in actual["models"]
            .as_array()
            .unwrap()
            .iter()
            .zip(expected["models"].as_array().unwrap())
        {
            assert_eq!(actual["slug"], expected["slug"]);
            for (key, value) in expected.as_object().unwrap() {
                assert_eq!(
                    &actual[key], value,
                    "version {} model {} field {key}",
                    case["version"], actual["slug"]
                );
            }
            assert_eq!(
                actual.as_object().unwrap().len(),
                expected.as_object().unwrap().len(),
                "{}",
                actual["slug"]
            );
        }
    }
    let grok = json_body(
        fixture
            .call_headers(
                "/v1/models?client_version=0.137.0",
                Value::Null,
                &[
                    ("authorization", "Bearer config-secret"),
                    ("user-agent", "GROK-SHELL/0.2"),
                    ("anthropic-version", "2023-06-01"),
                ],
            )
            .await,
    )
    .await;
    assert_eq!(grok["data"][0]["api_backend"], "responses");
    fixture.state.coordinator.tasks.join().await.unwrap();
}

#[tokio::test]
async fn pretoken_flag_defers_headers_and_dropped_tick_body_cancels_one_attempt() {
    for pretoken in [false, true] {
        let mut fixture = Fixture::new().await;
        *fixture.state.config.write().unwrap() = Arc::new(Config::parse_yaml(format!("requests:\n  streaming: {{keepalive-seconds: 1, send-keepalive-before-ft: {pretoken}}}\napi-keys: [config-secret]\n").as_bytes()).unwrap());
        let _: Value = fixture
            .adapter
            .native
            .rpc(
                CancellationToken::new(),
                "fixture.hold",
                &json!({"fail":true}),
            )
            .await
            .unwrap();
        let app = routes(fixture.state.clone());
        let response = tokio::spawn(async move {
            app.oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .header("authorization", "Bearer config-secret")
                    .body(Body::from(
                        r#"{"model":"public","messages":[],"stream":true}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap()
        });
        fixture.event("gated").await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(2)).await;
        if pretoken {
            let mut body = response.await.unwrap().into_body();
            assert_eq!(
                body.frame().await.unwrap().unwrap().into_data().unwrap(),
                ": keep-alive\n\n"
            );
            drop(body);
        } else {
            assert!(
                !response.is_finished(),
                "pretoken disabled must retain error status before first data"
            );
            tokio::time::resume();
            let _: Value = fixture
                .adapter
                .native
                .rpc(CancellationToken::new(), "fixture.unblock", &json!({}))
                .await
                .unwrap();
            let response = response.await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
            assert!(
                !String::from_utf8_lossy(&to_bytes(response.into_body(), 1 << 20).await.unwrap())
                    .contains("keep-alive")
            );
            let completion = fixture.event("complete").await;
            assert_eq!(completion.request["Outcome"], "failed");
            assert_eq!(completion.request["StatusCode"], 502);
            tokio::time::timeout(
                Duration::from_secs(3),
                fixture.state.coordinator.tasks.join(),
            )
            .await
            .expect("failed attempt did not drain")
            .unwrap();
        }
        if pretoken {
            tokio::time::resume();
            fixture.event("canceled").await;
            let completion = fixture.event("complete").await;
            assert_eq!(completion.request["Outcome"], "canceled");
            assert_eq!(completion.request["StatusCode"], 0);
            tokio::time::timeout(
                Duration::from_secs(3),
                fixture.state.coordinator.tasks.join(),
            )
            .await
            .expect("canceled native attempt did not drain")
            .unwrap();
            let _: Value = fixture
                .adapter
                .native
                .rpc(CancellationToken::new(), "fixture.unblock", &json!({}))
                .await
                .unwrap();
        }
        let logs: Vec<_> = std::fs::read_dir(fixture._directory.path().join("logs"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(logs.len(), 1);
        if pretoken {
            let log = std::fs::read_to_string(&logs[0]).unwrap();
            let response = log.split("=== RESPONSE ===").nth(1).unwrap();
            assert!(response.contains("Body:\n: keep-alive\n\n"), "{response}");
            assert!(!response.contains("gated upstream failed"), "{response}");
        }
        while let Ok(event) = fixture.events.try_recv() {
            assert_ne!(event.name, "complete", "duplicate request completion");
            assert_ne!(event.name, "gated", "unexpected second native attempt");
        }
    }
}

#[tokio::test]
async fn disabled_ticks_still_project_protocol_errors_and_finalize_capture_once() {
    for (path, input) in [
        (
            "/v1/chat/completions",
            json!({"model":"public","messages":[],"stream":true}),
        ),
        (
            "/v1/completions",
            json!({"model":"public","prompt":"hi","stream":true}),
        ),
        (
            "/v1/messages",
            json!({"model":"public","messages":[],"stream":true}),
        ),
        (
            "/v1beta/models/public:streamGenerateContent?alt=sse",
            json!({"contents":[]}),
        ),
        (
            "/v1beta/interactions",
            json!({"model":"public","input":"hi","stream":true}),
        ),
        (
            "/v1/chat/completions",
            json!({"model":"public","messages":[]}),
        ),
        ("/v1/messages", json!({"model":"public","messages":[]})),
        (
            "/v1beta/models/public:generateContent",
            json!({"contents":[]}),
        ),
        (
            "/v1beta/interactions",
            json!({"model":"public","input":"hi"}),
        ),
    ] {
        let mut fixture = Fixture::new().await;
        *fixture.state.config.write().unwrap() = Arc::new(Config::parse_yaml(b"requests:\n  streaming: {keepalive-seconds: 0, send-keepalive-before-ft: true}\n  nonstream-keepalive-interval: 0\napi-keys: [config-secret]\n").unwrap());
        let _: Value = fixture
            .adapter
            .native
            .rpc(
                CancellationToken::new(),
                "fixture.hold",
                &json!({"fail":true}),
            )
            .await
            .unwrap();
        let app = routes(fixture.state.clone());
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("authorization", "Bearer config-secret")
            .header("content-type", "application/json")
            .body(Body::from(input.to_string()))
            .unwrap();
        let response = tokio::spawn(async move { app.oneshot(request).await.unwrap() });
        fixture.event("gated").await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(
            !response.is_finished(),
            "zero interval committed headers: {path}"
        );
        tokio::time::resume();
        let _: Value = fixture
            .adapter
            .native
            .rpc(CancellationToken::new(), "fixture.unblock", &json!({}))
            .await
            .unwrap();
        let response = response.await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY, "{path}");
        assert_eq!(response.headers()["content-type"], "application/json");
        let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let error: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(
            error["error"]["message"]
                .as_str()
                .unwrap()
                .contains("gated upstream failed"),
            "{path}: {error}"
        );
        if path == "/v1/messages" {
            assert_eq!(error["type"], "error");
            assert_eq!(error["error"]["type"], "api_error");
        }
        let completion = fixture.event("complete").await;
        assert_eq!(completion.request["Outcome"], "failed");
        assert_eq!(completion.request["StatusCode"], 502);
        fixture.state.coordinator.tasks.join().await.unwrap();
        let logs: Vec<_> = std::fs::read_dir(fixture._directory.path().join("logs"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(logs.len(), 1, "{path}");
        let log = std::fs::read_to_string(&logs[0]).unwrap();
        let section = log.split("=== RESPONSE ===").nth(1).unwrap();
        assert!(
            section.contains(&format!("Body:\n{}", String::from_utf8_lossy(&bytes))),
            "{path}: {section}"
        );
    }
}

#[tokio::test]
async fn catalog_reads_live_templates_and_global_native_executor_capabilities() {
    let fixture = Fixture::new().await;
    *fixture.state.config.write().unwrap() = Arc::new(
        Config::parse_yaml(
            b"client:\n  codex:\n    enable-apply-patch: true\napi-keys: [config-secret]\n",
        )
        .unwrap(),
    );
    for id in ["c1", "c2", "c3", "c4"] {
        fixture.state.coordinator.registry.unregister(id);
    }
    let model = "claude-sonnet-4-6";
    for (id, provider, web_search) in [("c1", "claude", true), ("c2", "other", false)] {
        fixture.state.coordinator.registry.register(
            id.into(),
            provider.into(),
            vec![Arc::new(ModelInfo {
                id: model.into(),
                native_capabilities: Some(json!({"web_search":web_search})),
                ..Default::default()
            })]
            .into(),
        );
        fixture
            .state
            .coordinator
            .scheduler
            .register(Arc::new(CredentialSnapshot {
                id: id.into(),
                provider: provider.into(),
                models: vec![model.into()].into(),
                ..Default::default()
            }))
            .unwrap();
    }
    let transport = Arc::new(Transport::new(Default::default()).unwrap());
    let kv = Arc::new(
        oxyproxy_api::runtime::kv::BoltStore::open(&fixture._directory.path().join("kv.db"))
            .unwrap(),
    );
    fixture.state.coordinator.register_executor(
        "claude".into(),
        Arc::new(ProviderExecutor::Claude(
            oxyproxy_api::providers::claude::ClaudeProvider::new(
                transport.clone(),
                None,
                Arc::new(json!({})),
                fixture.state.catalogs.clone(),
                oxyproxy_api::providers::claude::ClaudeState::Local(kv),
            ),
        )),
    );
    let (_, _, templates) = fixture.state.catalogs.codex_snapshot();
    let mut templates = templates.to_vec();
    let mut template = templates
        .iter()
        .find(|entry| entry["slug"] == "gpt-5.5")
        .unwrap()
        .clone();
    template["slug"] = json!(format!(" {model} "));
    template["display_name"] = json!("Published template");
    template["supports_search_tool"] = json!(true);
    templates.retain(|entry| entry["slug"] != model);
    templates.push(template);
    fixture
        .state
        .catalogs
        .publish_codex(&serde_json::to_vec(&json!({"models":templates})).unwrap())
        .unwrap();
    oxyproxy_api::translate::claude::set_client_tool_search_enabled(true);
    let global = json_body(
        fixture
            .call("/v1/models?client_version=cpa", Value::Null)
            .await,
    )
    .await;
    assert_eq!(global["models"][0]["apply_patch_tool_type"], Value::Null);
    assert_eq!(global["models"][0]["supports_search_tool"], false);
    assert_eq!(global["models"][0]["cpa_capabilities"]["web_search"], false);
    fixture.state.coordinator.register_executor(
        "claude".into(),
        Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
            "claude".into(),
            transport,
            None,
            Arc::new(json!({})),
            fixture.state.catalogs.clone(),
            None,
        ))),
    );
    templates.last_mut().unwrap()["display_name"] = json!("Republished template");
    fixture
        .state
        .catalogs
        .publish_codex(&serde_json::to_vec(&json!({"models":templates})).unwrap())
        .unwrap();
    let scoped = json_body(
        fixture
            .call_headers(
                "/v1/models?client_version=cpa",
                Value::Null,
                &[("authorization", "Bearer config-secret")],
            )
            .await,
    )
    .await;
    assert_eq!(scoped["models"][0]["display_name"], "Republished template");
    assert_eq!(scoped["models"][0]["supports_search_tool"], false);
    assert_eq!(scoped["models"][0]["apply_patch_tool_type"], Value::Null);
    oxyproxy_api::translate::claude::set_client_tool_search_enabled(false);
    fixture.state.coordinator.tasks.join().await.unwrap();
}

async fn install_bootstrap_upstream(
    fixture: &Fixture,
    upstream: Router,
    action: Option<&str>,
    retry: oxyproxy_api::scheduler::RetryConfig,
) -> tokio::task::JoinHandle<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    fixture.state.coordinator.scheduler.set_retry_config(retry);
    for id in ["bootstrap-c1", "bootstrap-c2"] {
        fixture
            .state
            .coordinator
            .scheduler
            .register(Arc::new(CredentialSnapshot {
                id: id.into(),
                provider: "bootstrap".into(),
                status: "active".into(),
                capacity: 1,
                proxy_url: "direct".into(),
                models: Arc::from([Arc::from("bootstrap-model")]),
                attributes: BTreeMap::from([
                    ("api_key".into(), id.into()),
                    ("base_url".into(), base.clone()),
                ]),
                metadata: action
                    .map(|action| {
                        BTreeMap::from([(
                            "request_scoped_errors".into(),
                            json!([{
                                "status":429,"match":["bootstrap rejection"],"action":action
                            }]),
                        )])
                    })
                    .unwrap_or_default(),
                ..Default::default()
            }))
            .unwrap();
        fixture.state.coordinator.registry.register(
            id.into(),
            "bootstrap".into(),
            Arc::from([Arc::new(ModelInfo {
                id: "bootstrap-model".into(),
                ..Default::default()
            })]),
        );
    }
    fixture.state.coordinator.register_executor(
        "bootstrap".into(),
        Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
            "bootstrap".into(),
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        ))),
    );
    server
}

fn bootstrap_leases_released(fixture: &Fixture) {
    for id in ["bootstrap-c1", "bootstrap-c2"] {
        let request = oxyproxy_api::core::SelectionRequest {
            provider: "bootstrap".into(),
            model: "bootstrap-model".into(),
            scope: oxyproxy_api::core::ScopeSnapshot {
                credentials: Some(Arc::new([Arc::from(id)].into_iter().collect())),
                ..Default::default()
            },
            ..Default::default()
        };
        let now = std::time::Instant::now() + Duration::from_secs(86400);
        let lease = fixture
            .state
            .coordinator
            .scheduler
            .acquire(&request, now)
            .expect("attempt released its slot");
        assert!(
            fixture
                .state
                .coordinator
                .scheduler
                .acquire(&request, now)
                .is_err(),
            "release must not underflow capacity"
        );
        drop(lease);
    }
}

#[tokio::test]
async fn typed_bootstrap_retries_registered_http_routes_and_releases_leases() {
    for (path, input, marker) in [
        (
            "/v1/chat/completions",
            json!({"model":"bootstrap-model","messages":[],"stream":true,"unknown":{"keep":true}}),
            "bootstrap-ok",
        ),
        (
            "/v1/completions",
            json!({"model":"bootstrap-model","prompt":"hello","stream":true}),
            "bootstrap-ok",
        ),
        (
            "/v1/messages",
            json!({"model":"bootstrap-model","messages":[],"max_tokens":8,"stream":true}),
            "bootstrap-ok",
        ),
        (
            "/v1beta/models/bootstrap-model:streamGenerateContent?alt=sse",
            json!({"contents":[]}),
            "bootstrap-ok",
        ),
        (
            "/v1/responses",
            json!({"model":"bootstrap-model","input":"hello","stream":true}),
            "event: response.output_text.delta\n",
        ),
    ] {
        let mut fixture = Fixture::new().await;
        *fixture.state.config.write().unwrap() = Arc::new(Config::parse_yaml(b"api-keys: [config-secret]\nrequests:\n  streaming: {keepalive-seconds: 3600, send-keepalive-before-ft: true}\n").unwrap());
        fixture.enable_passthrough_headers();
        let (send, mut calls) = mpsc::unbounded_channel();
        let upstream = Router::new().route("/chat/completions", post(move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
            let send = send.clone();
            async move {
                let id = headers["authorization"].to_str().unwrap().to_owned();
                send.send((id.clone(), body)).unwrap();
                let body = if id.ends_with("c1") {
                    ": ignored\n\ndata: {\"error\":{\"status\":429,\"message\":\"bootstrap rejection\"}}\n\n"
                } else {
                    "data: {\"id\":\"final\",\"model\":\"bootstrap-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"bootstrap-ok\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n"
                };
                ([ ("content-type", "text/event-stream"), ("x-attempt", if id.ends_with("c1") { "c1" } else { "c2" }) ], body)
            }
        }));
        let server = install_bootstrap_upstream(&fixture, upstream, None, Default::default()).await;
        let app = routes(fixture.state.clone()).merge(
            oxyproxy_api::http::public::responses::http::routes(fixture.state.clone()),
        );
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer config-secret")
                    .body(Body::from(input.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        assert_eq!(response.headers()["x-attempt"], "c2", "{path}");
        let output = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let output = String::from_utf8(output.to_vec()).unwrap();
        assert_eq!(output.matches(marker).count(), 1, "{path}: {output}");
        assert!(!output.contains("bootstrap rejection"), "{path}: {output}");
        if path == "/v1/responses" {
            assert_eq!(
                output.matches("event: response.created\n").count(),
                1,
                "{output}"
            );
            assert_eq!(
                output.matches("event: response.completed\n").count(),
                1,
                "{output}"
            );
        }
        let first = calls.recv().await.unwrap();
        let second = calls.recv().await.unwrap();
        assert_eq!(
            (first.0.as_str(), second.0.as_str()),
            ("Bearer bootstrap-c1", "Bearer bootstrap-c2")
        );
        assert_eq!(
            first.1, second.1,
            "retry must prepare from the immutable baseline"
        );
        fixture.state.coordinator.tasks.join().await.unwrap();
        bootstrap_leases_released(&fixture);
        let complete = fixture.event("complete").await;
        assert_eq!(complete.request["Outcome"], "succeeded");
        assert!(
            !std::iter::from_fn(|| fixture.events.try_recv().ok())
                .any(|event| event.name == "complete")
        );
        server.abort();
    }
}

#[tokio::test]
async fn typed_bootstrap_actions_retry_budget_and_retry_after_presence() {
    for (action, cap, expected) in [
        ("stop", 0, 1),
        ("stop-and-cooldown", 0, 1),
        ("continue", 0, 2),
        ("continue-and-cooldown", 0, 2),
        ("continue", 1, 1),
    ] {
        for retry_after in [None, Some("0")] {
            let mut fixture = Fixture::new().await;
            fixture.enable_passthrough_headers();
            let (send, mut calls) = mpsc::unbounded_channel();
            let upstream = Router::new().route("/chat/completions", post(move |headers: HeaderMap| {
                let send = send.clone();
                async move {
                    let id = headers["authorization"].to_str().unwrap().to_owned();
                    send.send(id.clone()).unwrap();
                    let mut headers = HeaderMap::new();
                    headers.insert("content-type", "text/event-stream".parse().unwrap());
                    headers.insert("x-attempt", if id.ends_with("c1") { "c1" } else { "c2" }.parse().unwrap());
                    if let Some(value) = retry_after { headers.insert("retry-after", value.parse().unwrap()); }
                    (headers, if id.ends_with("c1") {
                        "data: {\"error\":{\"status\":429,\"message\":\"bootstrap rejection\"}}\n\n"
                    } else { "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n" })
                }
            }));
            let server = install_bootstrap_upstream(
                &fixture,
                upstream,
                Some(action),
                oxyproxy_api::scheduler::RetryConfig {
                    max_retry_credentials: cap,
                    ..Default::default()
                },
            )
            .await;
            let response = fixture
                .call(
                    "/v1/chat/completions",
                    json!({"model":"bootstrap-model","messages":[],"stream":true}),
                )
                .await;
            assert_eq!(
                response.status().as_u16(),
                if expected == 1 { 429 } else { 200 },
                "{action} cap={cap}"
            );
            assert_eq!(
                response.headers()["x-attempt"],
                if expected == 1 { "c1" } else { "c2" }
            );
            assert_eq!(
                response
                    .headers()
                    .get("retry-after")
                    .map(|v| v.to_str().unwrap()),
                retry_after
            );
            to_bytes(response.into_body(), 1 << 20).await.unwrap();
            fixture.state.coordinator.tasks.join().await.unwrap();
            bootstrap_leases_released(&fixture);
            assert_eq!(
                std::iter::from_fn(|| calls.try_recv().ok()).count(),
                expected as usize
            );
            let available = fixture
                .state
                .coordinator
                .scheduler
                .acquire(
                    &oxyproxy_api::core::SelectionRequest {
                        provider: "bootstrap".into(),
                        model: "bootstrap-model".into(),
                        scope: oxyproxy_api::core::ScopeSnapshot {
                            credentials: Some(Arc::new(
                                [Arc::from("bootstrap-c1")].into_iter().collect(),
                            )),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    std::time::Instant::now(),
                )
                .is_ok();
            assert_eq!(available, !action.ends_with("cooldown"), "{action}");
            fixture.event("complete").await;
            server.abort();
        }
    }
}

#[tokio::test]
async fn configured_source_bootstrap_retry_reselects_and_retains_one_admission() {
    let mut fixture = Fixture::new().await;
    let config = Arc::new(Config::parse_yaml(b"api-keys: [config-secret]\npassthrough-headers: true\nrequests:\n  streaming:\n    bootstrap-retries: 1\n").unwrap());
    *fixture.state.config.write().unwrap() = config.clone();
    fixture.state.coordinator.set_config(config);
    let (send, mut calls) = mpsc::unbounded_channel();
    let upstream = Router::new().route("/chat/completions", post(move |headers: HeaderMap| {
        let send = send.clone();
        async move {
            let auth = headers["authorization"].to_str().unwrap().to_owned();
            send.send(auth.clone()).unwrap();
            let (status, body, attempt) = if auth.ends_with("c1") {
                (StatusCode::OK, "data: {\"error\":{\"status\":429,\"message\":\"upstream bootstrap failure\"}}\n\n", "c1")
            } else {
                (StatusCode::OK, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"source-ok\"},\"finish_reason\":null}]}\n\ndata: [DONE]\n\n", "c2")
            };
            let mut response = axum::response::Response::new(Body::from(body));
            *response.status_mut() = status;
            response.headers_mut().insert("x-attempt", attempt.parse().unwrap());
            if status == StatusCode::OK {
                response.headers_mut().insert("content-type", "text/event-stream".parse().unwrap());
            } else {
                response.headers_mut().insert("retry-after", "0".parse().unwrap());
            }
            response
        }
    }));
    let server = install_bootstrap_upstream(
        &fixture,
        upstream,
        None,
        oxyproxy_api::scheduler::RetryConfig {
            request_retry: 0,
            max_retry_credentials: 1,
            ..Default::default()
        },
    )
    .await;
    let response = fixture
        .call(
            "/v1/chat/completions",
            json!({"model":"bootstrap-model","messages":[],"stream":true}),
        )
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-attempt"], "c2");
    let output = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    assert!(String::from_utf8_lossy(&output).contains("source-ok"));
    assert_eq!(calls.recv().await.unwrap(), "Bearer bootstrap-c1");
    assert_eq!(calls.recv().await.unwrap(), "Bearer bootstrap-c2");
    assert!(calls.try_recv().is_err());
    fixture.state.coordinator.tasks.join().await.unwrap();
    bootstrap_leases_released(&fixture);
    fixture.event("complete").await;
    server.abort();
}

#[tokio::test]
async fn source_bootstrap_retry_default_zero_preserves_status_headers_and_retry_after() {
    for bootstrap_retries in [0, 1] {
        let mut fixture = Fixture::new().await;
        let config = Arc::new(Config::parse_yaml(format!("api-keys: [config-secret]\npassthrough-headers: true\nrequests:\n  streaming:\n    bootstrap-retries: {bootstrap_retries}\n").as_bytes()).unwrap());
        *fixture.state.config.write().unwrap() = config.clone();
        fixture.state.coordinator.set_config(config);
        let (send, mut calls) = mpsc::unbounded_channel();
        let upstream = Router::new().route(
            "/chat/completions",
            post(move |headers: HeaderMap| {
                let send = send.clone();
                async move {
                    let auth = headers["authorization"].to_str().unwrap().to_owned();
                    send.send(auth).unwrap();
                    let mut response =
                        axum::response::Response::new(Body::from("original upstream failure"));
                    *response.status_mut() = StatusCode::TOO_MANY_REQUESTS;
                    response
                        .headers_mut()
                        .insert("retry-after", "0".parse().unwrap());
                    response
                        .headers_mut()
                        .insert("x-upstream-error", "preserved".parse().unwrap());
                    response
                }
            }),
        );
        let server = install_bootstrap_upstream(
            &fixture,
            upstream,
            None,
            oxyproxy_api::scheduler::RetryConfig {
                request_retry: 0,
                max_retry_credentials: 1,
                ..Default::default()
            },
        )
        .await;
        let response = fixture
            .call(
                "/v1/chat/completions",
                json!({"model":"bootstrap-model","messages":[],"stream":true}),
            )
            .await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()["retry-after"], "0");
        assert_eq!(response.headers()["x-upstream-error"], "preserved");
        assert_eq!(calls.recv().await.unwrap(), "Bearer bootstrap-c1");
        assert!(calls.try_recv().is_err());
        to_bytes(response.into_body(), 1 << 20).await.unwrap();
        fixture.state.coordinator.tasks.join().await.unwrap();
        bootstrap_leases_released(&fixture);
        fixture.event("complete").await;
        server.abort();
    }
}

#[tokio::test]
async fn configured_source_bootstrap_retry_restarts_responses_http_stream() {
    let mut fixture = Fixture::new().await;
    let config = Arc::new(Config::parse_yaml(b"api-keys: [config-secret]\npassthrough-headers: true\nrequests:\n  streaming:\n    bootstrap-retries: 1\n").unwrap());
    *fixture.state.config.write().unwrap() = config.clone();
    fixture.state.coordinator.set_config(config);
    let (send, mut calls) = mpsc::unbounded_channel();
    let upstream = Router::new().route("/chat/completions", post(move |headers: HeaderMap| {
        let send = send.clone();
        async move {
            let auth = headers["authorization"].to_str().unwrap().to_owned();
            send.send(auth.clone()).unwrap();
            let (status, body, attempt) = if auth.ends_with("c1") {
                (StatusCode::OK, "data: {\"error\":{\"status\":429,\"message\":\"upstream bootstrap failure\"}}\n\n", "c1")
            } else {
                (StatusCode::OK, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"source-ok\"},\"finish_reason\":null}]}\n\ndata: [DONE]\n\n", "c2")
            };
            let mut response = axum::response::Response::new(Body::from(body));
            *response.status_mut() = status;
            response.headers_mut().insert("x-attempt", attempt.parse().unwrap());
            if status == StatusCode::OK {
                response.headers_mut().insert("content-type", "text/event-stream".parse().unwrap());
            }
            response
        }
    }));
    let server = install_bootstrap_upstream(
        &fixture,
        upstream,
        None,
        oxyproxy_api::scheduler::RetryConfig {
            request_retry: 0,
            max_retry_credentials: 1,
            ..Default::default()
        },
    )
    .await;
    let app = routes(fixture.state.clone()).merge(
        oxyproxy_api::http::public::responses::http::routes(fixture.state.clone()),
    );
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("authorization", "Bearer config-secret")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"model":"bootstrap-model","input":"hello","stream":true}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-attempt"], "c2");
    let output = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    assert!(String::from_utf8_lossy(&output).contains("source-ok"));
    assert_eq!(calls.recv().await.unwrap(), "Bearer bootstrap-c1");
    assert_eq!(calls.recv().await.unwrap(), "Bearer bootstrap-c2");
    assert!(calls.try_recv().is_err());
    fixture.state.coordinator.tasks.join().await.unwrap();
    bootstrap_leases_released(&fixture);
    fixture.event("complete").await;
    server.abort();
}

#[tokio::test]
async fn ignored_completion_output_does_not_commit_but_first_deliverable_does() {
    for real_first in [false, true] {
        let mut fixture = Fixture::new().await;
        let (chunks, received) = mpsc::channel::<Result<Bytes, std::io::Error>>(2);
        let received = Arc::new(tokio::sync::Mutex::new(Some(received)));
        let (calls, mut called) = mpsc::unbounded_channel();
        let upstream = Router::new().route("/chat/completions", post(move |headers: HeaderMap| {
            let received = received.clone(); let calls = calls.clone();
            async move {
                let id = headers["authorization"].to_str().unwrap().to_owned();
                calls.send(id.clone()).unwrap();
                let body = if id.ends_with("c1") {
                    Body::from_stream(futures_util::stream::unfold(received.lock().await.take().unwrap(), |mut receiver| async move { receiver.recv().await.map(|chunk| (chunk, receiver)) }))
                } else { Body::from("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"retried\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n") };
                ([ ("content-type", "text/event-stream") ], body)
            }
        }));
        let server = install_bootstrap_upstream(&fixture, upstream, None, Default::default()).await;
        let app = routes(fixture.state.clone());
        let task = tokio::spawn(async move {
            app.oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/completions")
                    .header("authorization", "Bearer config-secret")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"model":"bootstrap-model","prompt":"hello","stream":true}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap()
        });
        assert_eq!(called.recv().await.unwrap(), "Bearer bootstrap-c1");
        chunks.send(Ok(Bytes::from_static(if real_first {
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"first-real\"},\"finish_reason\":null}]}\n\n"
        } else { b"data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}\n\n" }))).await.unwrap();
        if real_first {
            let response = task.await.unwrap();
            let mut body = response.into_body();
            let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
            assert!(String::from_utf8_lossy(&first).contains("first-real"));
            chunks
                .send(Ok(Bytes::from_static(
                    b"data: {\"error\":{\"status\":429,\"message\":\"bootstrap rejection\"}}\n\n",
                )))
                .await
                .unwrap();
            drop(chunks);
            let rest = to_bytes(body, 1 << 20).await.unwrap();
            assert!(String::from_utf8_lossy(&rest).contains("bootstrap rejection"));
            fixture.state.coordinator.tasks.join().await.unwrap();
            bootstrap_leases_released(&fixture);
            assert!(called.try_recv().is_err());
        } else {
            assert!(!task.is_finished());
            chunks
                .send(Ok(Bytes::from_static(
                    b"data: {\"error\":{\"status\":429,\"message\":\"bootstrap rejection\"}}\n\n",
                )))
                .await
                .unwrap();
            drop(chunks);
            let response = task.await.unwrap();
            let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
            assert_eq!(
                String::from_utf8_lossy(&bytes).matches("retried").count(),
                1
            );
            assert_eq!(called.recv().await.unwrap(), "Bearer bootstrap-c2");
            fixture.state.coordinator.tasks.join().await.unwrap();
            bootstrap_leases_released(&fixture);
        }
        fixture.event("complete").await;
        server.abort();
    }
}

#[tokio::test]
async fn heartbeat_commit_and_cancellation_while_bootstrapping_never_replay() {
    for heartbeat in [true, false] {
        let mut fixture = Fixture::new().await;
        *fixture.state.config.write().unwrap() = Arc::new(Config::parse_yaml(b"api-keys: [config-secret]\nrequests:\n  streaming: {keepalive-seconds: 1, send-keepalive-before-ft: true}\n").unwrap());
        let (chunks, received) = mpsc::channel::<Result<Bytes, std::io::Error>>(2);
        let received = Arc::new(tokio::sync::Mutex::new(Some(received)));
        let (send, mut called) = mpsc::unbounded_channel();
        let upstream = Router::new().route(
            "/chat/completions",
            post(move || {
                let received = received.clone();
                let send = send.clone();
                async move {
                    send.send(()).unwrap();
                    let receiver = received.lock().await.take().expect("must not replay");
                    (
                        [("content-type", "text/event-stream")],
                        Body::from_stream(futures_util::stream::unfold(
                            receiver,
                            |mut receiver| async move {
                                receiver.recv().await.map(|chunk| (chunk, receiver))
                            },
                        )),
                    )
                }
            }),
        );
        let server =
            install_bootstrap_upstream(&fixture, upstream, Some("continue"), Default::default())
                .await;
        let app = routes(fixture.state.clone());
        let task = tokio::spawn(async move {
            app.oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .header("authorization", "Bearer config-secret")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"model":"bootstrap-model","messages":[],"stream":true}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap()
        });
        called.recv().await.unwrap();
        if heartbeat {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(1)).await;
            let response = task.await.unwrap();
            let mut body = response.into_body();
            assert_eq!(
                body.frame().await.unwrap().unwrap().into_data().unwrap(),
                ": keep-alive\n\n"
            );
            tokio::time::resume();
            chunks
                .send(Ok(Bytes::from_static(
                    b"data: {\"error\":{\"status\":429,\"message\":\"bootstrap rejection\"}}\n\n",
                )))
                .await
                .unwrap();
            drop(chunks);
            let tail = to_bytes(body, 1 << 20).await.unwrap();
            assert!(String::from_utf8_lossy(&tail).contains("bootstrap rejection"));
        } else {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            drop(chunks);
        }
        fixture.state.coordinator.tasks.join().await.unwrap();
        bootstrap_leases_released(&fixture);
        assert!(called.try_recv().is_err());
        fixture.event("complete").await;
        server.abort();
    }
}

#[tokio::test]
async fn fragmented_bootstrap_overflow_is_bounded_and_not_replayed() {
    let mut fixture = Fixture::new().await;
    let config = Arc::new(
        Config::parse_yaml(
            b"api-keys: [config-secret]\nrequests:\n  streaming:\n    bootstrap-retries: 1\n",
        )
        .unwrap(),
    );
    *fixture.state.config.write().unwrap() = config.clone();
    fixture.state.coordinator.set_config(config);
    let (send, mut calls) = mpsc::unbounded_channel();
    let upstream = Router::new().route(
        "/chat/completions",
        post(move || {
            let send = send.clone();
            async move {
                send.send(()).unwrap();
                let chunks = std::iter::once(Ok::<_, std::io::Error>(Bytes::from_static(
                    b"data: {\"unfinished\":\"",
                )))
                .chain((0..129).map(|_| Ok(Bytes::from(vec![b'x'; 64 << 10]))));
                (
                    [("content-type", "text/event-stream")],
                    Body::from_stream(futures_util::stream::iter(chunks)),
                )
            }
        }),
    );
    let server =
        install_bootstrap_upstream(&fixture, upstream, Some("continue"), Default::default()).await;
    let response = fixture
        .call(
            "/v1/chat/completions",
            json!({"model":"bootstrap-model","messages":[],"stream":true}),
        )
        .await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("exceeds 8 MiB"));
    fixture.state.coordinator.tasks.join().await.unwrap();
    bootstrap_leases_released(&fixture);
    assert_eq!(std::iter::from_fn(|| calls.try_recv().ok()).count(), 1);
    fixture.event("complete").await;
    server.abort();
}

#[tokio::test]
async fn shared_stream_probe_retains_first_output_once_and_preserves_header_values() {
    use oxyproxy_api::core::{ExecutionResponse, stream_preparation::AttemptStreamPreparation};

    let mut headers = HeaderMap::new();
    headers.append(
        "x-stream-values",
        http::HeaderValue::from_bytes(b"first\x80").unwrap(),
    );
    headers.append("x-stream-values", http::HeaderValue::from_static("second"));
    let response = ExecutionResponse {
        status: StatusCode::OK,
        headers: headers.clone(),
        body: Body::from_stream(futures_util::stream::iter([
            Ok::<_, std::io::Error>(Bytes::new()),
            Ok(Bytes::from_static(b"first")),
            Ok(Bytes::new()),
            Ok(Bytes::from_static(b"second")),
        ])),
        incomplete: false,
        metadata: Default::default(),
    };
    let response = AttemptStreamPreparation::untracked(response)
        .bootstrap()
        .await
        .unwrap();
    assert_eq!(response.headers, headers);
    assert_eq!(
        response
            .headers
            .get_all("x-stream-values")
            .iter()
            .map(|value| value.as_bytes())
            .collect::<Vec<_>>(),
        [b"first\x80".as_slice(), b"second".as_slice()]
    );
    assert_eq!(to_bytes(response.body, 1024).await.unwrap(), "firstsecond");
}

#[tokio::test]
async fn shared_stream_probe_preserves_executor_error_identity_and_protocol_provenance() {
    use oxyproxy_api::core::{
        ExecutionResponse, ReplayDisposition,
        stream_preparation::{
            AttemptStreamPreparation, StreamFailureOrigin, StreamPreparationFailure,
        },
    };

    for origin in [
        StreamFailureOrigin::ExecutorChunk,
        StreamFailureOrigin::ProtocolValidation,
    ] {
        let mut failure = StreamPreparationFailure::message(
            StatusCode::TOO_MANY_REQUESTS,
            "typed failure",
            HeaderMap::new(),
            origin,
        );
        failure
            .error
            .headers
            .append("retry-after", http::HeaderValue::from_static("0"));
        failure
            .error
            .headers
            .append("x-values", http::HeaderValue::from_static("one"));
        failure
            .error
            .headers
            .append("x-values", http::HeaderValue::from_static("two"));
        failure.error.body = Bytes::from_static(b"original error bytes");
        failure.error.retry_after = Some(Duration::ZERO);
        failure.error.request_scoped = false;
        failure.error.credential_scoped = true;
        failure.error.accepted = true;
        failure.error.stream_truncated = true;
        failure.error.transient_rate_limit = true;
        failure.error.replay = ReplayDisposition::StructuredRejection;
        let body_error = if origin == StreamFailureOrigin::ExecutorChunk {
            std::io::Error::other(failure.error.clone())
        } else {
            std::io::Error::other(failure.clone())
        };
        let response = ExecutionResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Body::from_stream(futures_util::stream::iter([
                Ok(Bytes::new()),
                Err(body_error),
            ])),
            incomplete: false,
            metadata: Default::default(),
        };
        let actual = AttemptStreamPreparation::untracked(response)
            .bootstrap()
            .await
            .err()
            .unwrap();
        assert_eq!(actual.origin, origin);
        assert_eq!(actual.error.status, failure.error.status);
        assert_eq!(actual.error.message, failure.error.message);
        assert_eq!(actual.error.body, failure.error.body);
        assert_eq!(actual.error.headers, failure.error.headers);
        assert_eq!(actual.error.retry_after, Some(Duration::ZERO));
        assert!(!actual.error.request_scoped);
        assert!(actual.error.credential_scoped);
        assert!(actual.error.accepted);
        assert!(actual.error.stream_truncated);
        assert!(actual.error.transient_rate_limit);
        assert_eq!(actual.error.replay, ReplayDisposition::StructuredRejection);
    }
}

#[tokio::test]
async fn native_stream_interceptors_drop_probe_chain_before_completion_presentation_and_keep_usage()
{
    let mut fixture = Fixture::new().await;
    let replacement = b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"intercepted-final\"},\"finish_reason\":null}]}\n\n";
    fixture
        .enable_stream_interception(true, replacement, false)
        .await;
    let (send, receive) = mpsc::channel::<Result<Bytes, std::io::Error>>(1);
    let receive = Arc::new(tokio::sync::Mutex::new(Some(receive)));
    let (called, mut calls) = mpsc::unbounded_channel();
    let upstream =
        Router::new().route(
            "/chat/completions",
            post(move || {
                let receive = receive.clone();
                let called = called.clone();
                async move {
                    called.send(()).unwrap();
                    let receive = receive.lock().await.take().expect("no replay");
                    (
                        [
                            ("content-type", "text/event-stream"),
                            ("x-raw-header", "private"),
                            ("connection", "x-upstream-private"),
                            ("x-upstream-private", "unchanged"),
                        ],
                        Body::from_stream(futures_util::stream::unfold(
                            receive,
                            |mut receive| async move {
                                receive.recv().await.map(|chunk| (chunk, receive))
                            },
                        )),
                    )
                }
            }),
        );
    let server = install_bootstrap_upstream(&fixture, upstream, None, Default::default()).await;
    let input = json!({"model":"bootstrap-model","prompt":"original-prompt","stream":true});
    let app = routes(fixture.state.clone());
    let request_body = input.to_string();
    let task = tokio::spawn(async move {
        app.oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/completions")
                .header("authorization", "Bearer config-secret")
                .header("content-type", "application/json")
                .header("x-stream-request", "snapshot")
                .body(Body::from(request_body))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    calls.recv().await.unwrap();
    assert!(
        !task.is_finished(),
        "native header init must wait for a nonempty executor payload"
    );
    while let Ok(event) = fixture.events.try_recv() {
        assert_ne!(event.name, "stream_intercept");
    }
    send.send(Ok(Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"drop-raw\"},\"finish_reason\":null}]}\n\n"))).await.unwrap();
    let init = fixture.event("stream_intercept").await;
    assert_eq!(init.request["ChunkIndex"], -1);
    assert_eq!(init.request["Body"], Value::Null);
    assert_eq!(init.request["HistoryChunks"], Value::Null);
    assert_eq!(decoded(&init.request, "OriginalRequest"), input);
    let captured = decoded(&init.request, "RequestBody");
    assert_eq!(captured["messages"][0]["content"], "original-prompt");
    assert_eq!(
        init.request["RequestHeaders"]["X-Stream-Request"],
        json!(["snapshot"])
    );
    assert_eq!(
        init.request["ResponseHeaders"]["X-Raw-Header"],
        json!(["private"])
    );
    assert_eq!(
        init.request["ResponseHeaders"]["Connection"],
        json!(["x-upstream-private"])
    );
    assert_eq!(
        json!(init.context.as_ref().unwrap().request_id.to_string()),
        init.request["RequestID"]
    );
    let dropped = fixture.event("stream_intercept").await;
    assert_eq!(dropped.request["ChunkIndex"], 0);
    let raw = STANDARD
        .decode(dropped.request["Body"].as_str().unwrap())
        .unwrap();
    assert!(String::from_utf8_lossy(&raw).contains("drop-raw"));
    assert_eq!(dropped.request["HistoryChunks"], Value::Null);
    assert!(
        !task.is_finished(),
        "dropped raw payload cannot commit success headers"
    );
    send.send(Ok(Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"second-raw\"},\"finish_reason\":null}]}\n\n"))).await.unwrap();
    let next = fixture.event("stream_intercept").await;
    assert_eq!(next.request["ChunkIndex"], 1);
    assert!(
        String::from_utf8_lossy(
            &STANDARD
                .decode(next.request["Body"].as_str().unwrap())
                .unwrap()
        )
        .contains("chain-middle")
    );
    assert_eq!(
        next.request["ResponseHeaders"]["X-Chain-Step"],
        json!(["middle"])
    );
    assert_eq!(
        next.request["ResponseHeaders"]["X-Upstream-Private"],
        json!(["unchanged"])
    );
    assert_eq!(
        next.request["HistoryChunks"],
        Value::Null,
        "dropped/probed bytes are not history"
    );
    let response = task.await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let frozen = response.headers().clone();
    assert_eq!(frozen["x-stream-init"], "init");
    assert_eq!(frozen["x-stream-first"], "first");
    assert_eq!(
        frozen["x-stream-stage"], "payload",
        "auth-manager headers freeze after bootstrap"
    );
    assert_eq!(
        frozen
            .get_all("x-stream-values")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect::<Vec<_>>(),
        ["one", "two"]
    );
    assert!(!frozen.contains_key("x-raw-header"));
    assert!(!frozen.contains_key("x-upstream-private"));
    assert!(!frozen.contains_key("x-stream-later"));
    for unsafe_header in ["x-hidden", "set-cookie", "content-length"] {
        assert!(!frozen.contains_key(unsafe_header));
    }
    let mut body = response.into_body();
    let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
    let text = String::from_utf8_lossy(&first);
    assert!(
        text.contains("text_completion") && text.contains("intercepted-final"),
        "{text}"
    );
    assert!(!text.contains("chain-middle") && !text.contains("second-raw"));
    for index in 0..66 {
        let chunk = Bytes::from(format!(
            "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"history-{index}\"}},\"finish_reason\":null}}]}}\n\n"
        ));
        send.send(Ok(chunk)).await.unwrap();
        let observed = fixture.event("stream_intercept").await;
        assert_eq!(observed.request["ChunkIndex"], index + 2);
        let history = observed.request["HistoryChunks"].as_array().unwrap();
        assert_eq!(history.len(), (index as usize + 1).min(64));
        if index == 0 {
            assert_eq!(history, &[json!(STANDARD.encode(replacement))]);
        }
        let delivered = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(String::from_utf8_lossy(&delivered).contains(&format!("history-{index}")));
    }
    send.send(Ok(Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":120,\"prompt_tokens_details\":{\"cached_tokens\":20},\"completion_tokens\":40,\"total_tokens\":160}}\n\ndata: [DONE]\n\n"))).await.unwrap();
    drop(send);
    let later = fixture.event("stream_intercept").await;
    assert_eq!(later.request["ChunkIndex"], 68);
    let history = later.request["HistoryChunks"].as_array().unwrap();
    assert_eq!(history.len(), 64);
    for (entry, expected) in [
        (history.first().unwrap(), "history-2"),
        (history.last().unwrap(), "history-65"),
    ] {
        let bytes = STANDARD.decode(entry.as_str().unwrap()).unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains(expected));
    }
    let tail = to_bytes(body, 1 << 20).await.unwrap();
    assert!(
        !String::from_utf8_lossy(&tail).contains("intercepted-final"),
        "retained first chunk must be delivered once"
    );
    assert!(String::from_utf8_lossy(&tail).contains("[DONE]"));
    assert!(
        !frozen.contains_key("x-stream-later"),
        "later mutations cannot alter returned headers"
    );
    fixture.state.coordinator.tasks.join().await.unwrap();
    bootstrap_leases_released(&fixture);
    assert!(calls.try_recv().is_err());
    let record = fixture.publications.recv().await.unwrap();
    assert!(!record.failed);
    let detail = &record.detail;
    let breakdown = oxyproxy_api::usage::parse_token_breakdown(detail)
        .unwrap()
        .unwrap();
    assert_eq!(breakdown.input.uncached_tokens, 100);
    assert_eq!(breakdown.input.cache_read_tokens, 20);
    assert_eq!(breakdown.output.non_reasoning_tokens, 40);
    assert_eq!(
        breakdown.total_tokens, 160,
        "presentation replacement cannot corrupt provider accounting"
    );
    server.abort();
}

#[tokio::test]
async fn plugin_executor_stream_freezes_init_headers_and_runs_its_own_interceptor() {
    let mut fixture = Fixture::new().await;
    let replacement = b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"plugin-rewritten\"},\"finish_reason\":null}]}\n\n";
    fixture
        .enable_stream_interception(false, replacement, true)
        .await;
    let app = routes(fixture.state.clone());
    let task = tokio::spawn(async move {
        app.oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/completions")
                .header("authorization", "Bearer config-secret")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"model":"public","prompt":"hello","stream":true}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    let init = fixture.event("stream_intercept").await;
    assert_eq!(
        init.request["ChunkIndex"], -1,
        "direct plugin init runs before its held first payload"
    );
    assert_eq!(
        init.request["ResponseHeaders"]["X-Executor-Hook"],
        json!(["init"])
    );
    assert!(
        !task.is_finished(),
        "init body/drop must not supply a deliverable"
    );
    fixture
        .adapter
        .native
        .rpc::<Value>(CancellationToken::new(), "fixture.first", &json!({}))
        .await
        .unwrap();
    let raw = fixture.event("stream_intercept").await;
    assert_eq!(raw.request["ChunkIndex"], 0);
    let raw_body = STANDARD
        .decode(raw.request["Body"].as_str().unwrap())
        .unwrap();
    let raw_body = String::from_utf8_lossy(&raw_body);
    assert!(
        raw_body.contains("first") && raw_body.contains("delta"),
        "intercept the raw executor payload before completions framing"
    );
    assert_eq!(raw.request["HistoryChunks"], Value::Null);
    assert_eq!(
        raw.request["ResponseHeaders"]["X-Stream-Stage"],
        json!(["init"])
    );
    let response = task.await.unwrap();
    assert_eq!(response.headers()["x-stream-init"], "init");
    assert_eq!(response.headers()["x-executor-hook"], "init");
    assert_eq!(
        response.headers()["x-stream-stage"],
        "init",
        "direct plugin headers freeze before the payload mutation"
    );
    assert!(!response.headers().contains_key("x-stream-first"));
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    assert_eq!(
        response
            .headers()
            .get_all("x-stream-values")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect::<Vec<_>>(),
        ["one", "two"]
    );
    assert_eq!(response.headers()["connection"], "keep-alive");
    for unsafe_header in ["x-hidden", "set-cookie", "content-length"] {
        assert!(!response.headers().contains_key(unsafe_header));
    }
    assert!(!response.headers().contains_key("x-stream-later"));
    let mut body = response.into_body();
    let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
    let text = String::from_utf8_lossy(&first);
    assert!(text.contains("text_completion") && text.contains("plugin-rewritten"));
    fixture
        .adapter
        .native
        .rpc::<Value>(CancellationToken::new(), "fixture.release", &json!({}))
        .await
        .unwrap();
    let later = fixture.event("stream_intercept").await;
    assert_eq!(later.request["ChunkIndex"], 1);
    assert_eq!(
        later.request["HistoryChunks"],
        json!([STANDARD.encode(replacement)])
    );
    assert_eq!(
        later.request["ResponseHeaders"]["X-Chain-Step"],
        json!(["middle"])
    );
    assert_eq!(
        later.request["ResponseHeaders"]["X-Stream-Stage"],
        json!(["payload"]),
        "internal headers remain mutable after the downstream snapshot"
    );
    let tail = to_bytes(body, 1 << 20).await.unwrap();
    assert!(!String::from_utf8_lossy(&tail).contains("plugin-rewritten"));
    assert!(
        String::from_utf8_lossy(&tail)
            .contains("upstream stream closed before any chunk carried finish_reason")
    );
    fixture.state.coordinator.tasks.join().await.unwrap();
    let record = fixture.publications.recv().await.unwrap();
    assert!(!record.failed);
    assert_eq!(record.provider, "fixture");
    let detail = &record.detail;
    let breakdown = oxyproxy_api::usage::parse_token_breakdown(detail)
        .unwrap()
        .unwrap();
    assert_eq!(breakdown.input.uncached_tokens, 1);
    assert_eq!(breakdown.output.non_reasoning_tokens, 1);
    assert_eq!(
        breakdown.total_tokens, 2,
        "presentation replacement cannot corrupt native accounting"
    );
}

#[tokio::test]
async fn cancelling_native_stream_after_dropped_payload_stops_interception_without_replay() {
    let mut fixture = Fixture::new().await;
    fixture
        .enable_stream_interception(true, b"data: [DONE]\n\n", false)
        .await;
    let (send, receive) = mpsc::channel::<Result<Bytes, std::io::Error>>(1);
    let receive = Arc::new(tokio::sync::Mutex::new(Some(receive)));
    let (called, mut calls) = mpsc::unbounded_channel();
    let upstream =
        Router::new().route(
            "/chat/completions",
            post(move || {
                let receive = receive.clone();
                let called = called.clone();
                async move {
                    called.send(()).unwrap();
                    let receive = receive.lock().await.take().expect("no replay");
                    (
                        [("content-type", "text/event-stream")],
                        Body::from_stream(futures_util::stream::unfold(
                            receive,
                            |mut receive| async move {
                                receive.recv().await.map(|chunk| (chunk, receive))
                            },
                        )),
                    )
                }
            }),
        );
    let server = install_bootstrap_upstream(&fixture, upstream, None, Default::default()).await;
    let app = routes(fixture.state.clone());
    let task = tokio::spawn(async move {
        app.oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("authorization", "Bearer config-secret")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"model":"bootstrap-model","messages":[],"stream":true}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    calls.recv().await.unwrap();
    send.send(Ok(Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"drop\"},\"finish_reason\":null}]}\n\n"))).await.unwrap();
    assert_eq!(
        fixture.event("stream_intercept").await.request["ChunkIndex"],
        -1
    );
    assert_eq!(
        fixture.event("stream_intercept").await.request["ChunkIndex"],
        0
    );
    assert!(!task.is_finished());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    fixture.state.coordinator.tasks.join().await.unwrap();
    bootstrap_leases_released(&fixture);
    assert!(calls.try_recv().is_err());
    while let Ok(event) = fixture.events.try_recv() {
        assert_ne!(
            event.name, "stream_intercept",
            "cancellation cannot initialize/finish or intercept another payload"
        );
    }
    drop(send);
    server.abort();
}

#[tokio::test]
async fn upstream_plain_text_error_matches_cpa_http_envelope() {
    let fixture = Fixture::new().await;
    let upstream = Router::new().route(
        "/chat/completions",
        post(|| async { (StatusCode::INTERNAL_SERVER_ERROR, " \tupstream failure\r\n") }),
    );
    let server = install_bootstrap_upstream(&fixture, upstream, None, Default::default()).await;
    let response = fixture
        .call(
            "/v1/chat/completions",
            json!({"model":"bootstrap-model","messages":[]}),
        )
        .await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!(
        body,
        json!({"error":{"message":"upstream failure","type":"server_error","code":"internal_server_error"}})
    );
    fixture.state.coordinator.tasks.join().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn native_source_error_before_first_delivery_is_http_error_not_success_headers() {
    for after_drop in [false, true] {
        let mut fixture = Fixture::new().await;
        fixture
            .enable_stream_interception(true, b"data: [DONE]\n\n", false)
            .await;
        let upstream = Router::new().route("/chat/completions", post(move || async move {
            let prefix = if after_drop {
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"dropped\"},\"finish_reason\":null}]}\n\n"
            } else { "" };
            ([ ("content-type", "text/event-stream") ], format!("{prefix}data: {{\"error\":{{\"status\":422,\"message\":\"source failure\"}}}}\n\n"))
        }));
        let server = install_bootstrap_upstream(&fixture, upstream, None, Default::default()).await;
        let response = fixture
            .call(
                "/v1/chat/completions",
                json!({"model":"bootstrap-model","messages":[],"stream":true}),
            )
            .await;
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(!response.headers().contains_key("x-stream-init"));
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        assert!(String::from_utf8_lossy(&body).contains("source failure"));
        fixture.state.coordinator.tasks.join().await.unwrap();
        bootstrap_leases_released(&fixture);
        let mut indexes = Vec::new();
        while let Ok(event) = fixture.events.try_recv() {
            if event.name == "stream_intercept" {
                indexes.push(event.request["ChunkIndex"].as_i64().unwrap());
            }
        }
        assert_eq!(
            indexes,
            if after_drop { vec![-1, 0] } else { vec![] },
            "source errors cannot trigger delayed init or become intercepted payloads"
        );
        server.abort();
    }
}

#[tokio::test]
async fn active_http_stream_delivers_replacement_interceptor_after_publication() {
    let mut fixture = Fixture::new().await;
    fixture.stream_interceptor.native.rpc::<Value>(
        CancellationToken::new(), "fixture.configure_stream", &json!({
            "enabled":true, "drop_first":true,
            "body":STANDARD.encode(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"published-replacement\"},\"finish_reason\":null}]}\n\n"),
        }),
    ).await.unwrap();
    let (send, receive) = mpsc::channel::<Result<Bytes, std::io::Error>>(1);
    let receive = Arc::new(tokio::sync::Mutex::new(Some(receive)));
    let upstream =
        Router::new().route(
            "/chat/completions",
            post(move || {
                let receive = receive.clone();
                async move {
                    let receive = receive.lock().await.take().unwrap();
                    (
                        [("content-type", "text/event-stream")],
                        Body::from_stream(futures_util::stream::unfold(
                            receive,
                            |mut receive| async move {
                                receive.recv().await.map(|chunk| (chunk, receive))
                            },
                        )),
                    )
                }
            }),
        );
    let server = install_bootstrap_upstream(&fixture, upstream, None, Default::default()).await;
    let app = routes(fixture.state.clone());
    let task = tokio::spawn(async move {
        app.oneshot(
            Request::post("/v1/chat/completions")
                .header("authorization", "Bearer config-secret")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"model":"bootstrap-model","messages":[],"stream":true}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    send.send(Ok(Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"original-first\"},\"finish_reason\":null}]}\n\n"))).await.unwrap();
    let response = task.await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert!(String::from_utf8_lossy(&first).contains("original-first"));
    fixture
        .state
        .coordinator
        .set_plugins(Arc::from([fixture.stream_interceptor.clone()]));
    send.send(Ok(Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"second\"},\"finish_reason\":null}]}\n\n"))).await.unwrap();
    let replaced = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert!(String::from_utf8_lossy(&replaced).contains("published-replacement"));
    let observed = fixture.event("stream_intercept").await;
    assert_eq!(observed.request["ChunkIndex"], 1);
    assert_eq!(observed.request["HistoryChunks"], Value::Null);
    send.send(Ok(Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n"))).await.unwrap();
    drop(send);
    let tail = to_bytes(body, 1 << 20).await.unwrap();
    assert!(String::from_utf8_lossy(&tail).contains("[DONE]"));
    let observed = fixture.event("stream_intercept").await;
    let history = observed.request["HistoryChunks"].as_array().unwrap();
    assert_eq!(history.len(), 1);
    let prior = STANDARD.decode(history[0].as_str().unwrap()).unwrap();
    assert!(String::from_utf8_lossy(&prior).contains("published-replacement"));
    fixture.state.coordinator.tasks.join().await.unwrap();
    bootstrap_leases_released(&fixture);
    server.abort();
}

#[tokio::test]
async fn responses_route_delivers_fragmented_sse_json_from_native_interception() {
    let mut fixture = Fixture::new().await;
    fixture.stream_interceptor.native.rpc::<Value>(
        CancellationToken::new(), "fixture.configure_stream", &json!({
            "enabled":true,
            "body":STANDARD.encode(b"event: response.output_text.delta\r\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"frag"),
            "next_body":STANDARD.encode(b"mented\"}\r\n\r\nevent: response.completed\r\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"intercepted\",\"output\":[]}}\r\n\r\n"),
        }),
    ).await.unwrap();
    fixture
        .state
        .coordinator
        .set_plugins(Arc::from([fixture.stream_interceptor.clone()]));
    let upstream = Router::new().route("/chat/completions", post(|| async {
        ([("content-type", "text/event-stream")], Body::from_stream(futures_util::stream::iter([
            Ok::<_, std::io::Error>(Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"first\"},\"finish_reason\":null}]}\n\n")),
            Ok(Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n")),
        ])))
    }));
    let server = install_bootstrap_upstream(&fixture, upstream, None, Default::default()).await;
    let response = oxyproxy_api::http::public::responses::http::routes(fixture.state.clone())
        .oneshot(
            Request::post("/v1/responses")
                .header("authorization", "Bearer config-secret")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"model":"bootstrap-model","input":"hi","stream":true}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let output = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    let output = String::from_utf8(output.to_vec()).unwrap();
    let events: Vec<Value> = output
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(|data| serde_json::from_str(data.trim()).unwrap())
        .collect();
    assert_eq!(events[0]["type"], "response.output_text.delta");
    assert_eq!(events[0]["delta"], "fragmented");
    assert_eq!(events[1]["type"], "response.completed");
    assert_eq!(events[1]["response"]["id"], "intercepted");
    for index in [-1, 0, 1] {
        let observed = fixture.event("stream_intercept").await;
        assert_eq!(observed.request["ChunkIndex"], index);
        assert_eq!(
            observed.request["HistoryChunks"],
            Value::Null,
            "the partial JSON was still buffered when the next chunk arrived"
        );
    }
    fixture.state.coordinator.tasks.join().await.unwrap();
    bootstrap_leases_released(&fixture);
    server.abort();
}

#[tokio::test]
async fn authenticated_request_captures_peer_metadata_without_forwarding_secrets() {
    let fixture = Fixture::new().await;
    let mut request = Request::post("/v1/chat/completions?key=not-selected&alt=sse")
        .header("authorization", "Bearer not-selected")
        .header("x-goog-api-key", "config-secret")
        .header("x-forwarded-for", "198.51.100.2")
        .header("x-forwarded-for", "10.0.0.2")
        .header("x-real-ip", "127.0.0.1")
        .header("user-agent", " codex-fixture/1 ")
        .body(Body::from("{}"))
        .unwrap();
    request.extensions_mut().insert(axum::extract::ConnectInfo(
        "203.0.113.9:2345".parse::<std::net::SocketAddr>().unwrap(),
    ));
    let public = oxyproxy_api::http::public::request::read_request(&fixture.state, request)
        .await
        .unwrap();
    assert_eq!(public.access.principal.as_ref(), "config-secret");
    assert_eq!(public.access.provider.as_ref(), "config-inline");
    assert!(public.access.is_native_key);
    assert_eq!(public.client_metadata.client_ip.as_ref(), "203.0.113.9");
    assert_eq!(
        public.client_metadata.endpoint.as_ref(),
        "POST /v1/chat/completions"
    );
    assert_eq!(
        public.client_metadata.resolved_client_ip.as_ref(),
        "203.0.113.9",
        "untrusted peer cannot spoof the resolved client"
    );
    assert_eq!(
        public.client_metadata.x_forwarded_for.as_ref(),
        "198.51.100.2, 10.0.0.2"
    );
    assert_eq!(
        public.client_metadata.user_agent.as_ref(),
        "codex-fixture/1"
    );
    assert!(!public.headers.contains_key("authorization"));
    assert!(!public.headers.contains_key("x-goog-api-key"));
    assert_eq!(public.query, [("alt".to_owned(), "sse".to_owned())]);
    let context = public.context("public", "/v1/chat/completions", "openai", "openai");
    assert_eq!(context.access, public.access);
    assert_eq!(context.client_metadata, public.client_metadata);
    assert_eq!(
        context.client_key_hash,
        Some(Sha256::digest(b"config-secret").into())
    );
    assert_ne!(context.caller_scope.as_ref(), "config-secret");
    public.finish_capture(&fixture.state).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_chat_and_completions_frame_fragmented_payloads_once_with_or_without_done() {
    let mut fixture = Fixture::new().await;
    for path in ["/v1/chat/completions", "/v1/completions"] {
        for omit_done in [false, true] {
            let _: Value = fixture
                .adapter
                .native
                .rpc(
                    CancellationToken::new(),
                    "fixture.fragment",
                    &json!({"omit_done":omit_done}),
                )
                .await
                .unwrap();
            let input = if path == "/v1/completions" {
                json!({"model":"public","prompt":"hi","stream":true})
            } else {
                json!({"model":"public","messages":[],"stream":true})
            };
            let response = fixture.call(path, input).await;
            assert_eq!(response.status(), StatusCode::OK);
            let mut body = response.into_body().into_data_stream();
            let first = body.next().await.unwrap().unwrap();
            assert!(String::from_utf8_lossy(&first).contains("first"));
            let _: Value = fixture
                .adapter
                .native
                .rpc(CancellationToken::new(), "fixture.release", &json!({}))
                .await
                .unwrap();
            let mut wire = first.to_vec();
            while let Some(chunk) = body.next().await {
                wire.extend_from_slice(&chunk.unwrap());
            }
            let wire = String::from_utf8(wire).unwrap();
            assert!(!wire.contains("data: data:"), "{path}: {wire}");
            assert!(
                !wire.contains("keepalive") && !wire.contains("post-done"),
                "{path}: {wire}"
            );
            assert_eq!(wire.matches("data: [DONE]").count(), 1, "{path}: {wire}");
            let chunks: Vec<Value> = wire
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .filter(|payload| *payload != "[DONE]")
                .map(|payload| serde_json::from_str(payload).unwrap())
                .collect();
            assert_eq!(chunks.len(), 2);
            if path == "/v1/completions" {
                assert_eq!(chunks[0]["choices"][0]["text"], "first");
            } else {
                assert_eq!(chunks[0]["choices"][0]["delta"]["content"], "first");
            }
            fixture.event("complete").await;
            fixture.state.coordinator.tasks.join().await.unwrap();
        }
    }
}
