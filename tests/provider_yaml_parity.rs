use axum::{
    Router,
    body::{Body, to_bytes},
    routing::post,
};
use bytes::Bytes;
use http::{Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{ScopeSnapshot, SelectionRequest},
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::router,
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};
use tower::ServiceExt;

struct Fixture {
    root: tempfile::TempDir,
    app: Arc<Application>,
    router: Router,
}

impl Fixture {
    async fn new(mut document: Value) -> Self {
        let root = tempfile::tempdir().unwrap();
        let auth_dir = root.path().join("auth");
        document["auth-dir"] = json!(auth_dir);
        document["proxy-url"] = json!("direct");
        let path = root.path().join("config.yaml");
        let bytes = serde_json::to_vec(&document).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        let app = Application::open(
            Config::parse_yaml(&bytes).unwrap(),
            BackendConfig::Local {
                auth_dir,
                config_path: path,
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
        let output = Arc::new(RedisOutput::new(
            app.config.clone(),
            ManagementAuth::new(ManagementAuthConfig::default()),
            UsageOutput::default(),
        ));
        let router = router(app.clone(), output, None, None).await.unwrap();
        Self { root, app, router }
    }

    async fn reload(&self, mut document: Value) {
        document["auth-dir"] = json!(self.root.path().join("auth"));
        document["proxy-url"] = json!("direct");
        std::fs::write(self.root.path().join("config.yaml"), document.to_string()).unwrap();
        self.app.reload().await.unwrap();
    }

    async fn call(&self, path: &str, body: Option<Value>) -> (StatusCode, Value) {
        let request = if let Some(body) = body {
            Request::post(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap()
        } else {
            Request::get(path).body(Body::empty()).unwrap()
        };
        let response = self.router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }
}

#[tokio::test]
async fn explicit_nonpositive_weights_stay_ineligible_across_reload_and_recover() {
    let mut document = json!({"port":8317,"routing":{"strategy":"weighted-round-robin"},
        "openai-compatibility":[{"name":"weighted","base-url":"http://example.invalid/v1",
            "api-key-entries":[{"api-key":"zero","weight":0},{"api-key":"negative","weight":-4},
                {"api-key":"default"},{"api-key":"positive","weight":2}],
            "models":[{"name":"weighted-model"}]}]});
    let fixture = Fixture::new(document.clone()).await;
    let ids: HashSet<_> = fixture
        .app
        .scheduler
        .credentials()
        .iter()
        .map(|auth| auth.id.clone())
        .collect();
    for phase in 0..3 {
        if phase != 0 {
            document["openai-compatibility"][0]["api-key-entries"][0]["weight"] = json!(3);
            document["openai-compatibility"][0]["api-key-entries"][3]["weight"] =
                json!(if phase == 1 { 0 } else { 1 });
            fixture.reload(document.clone()).await;
        }
        let credentials = fixture.app.scheduler.credentials();
        assert_eq!(
            credentials
                .iter()
                .map(|auth| auth.id.clone())
                .collect::<HashSet<_>>(),
            ids
        );
        for credential in &credentials {
            let expected = match credential.attributes["api_key"].as_str() {
                "zero" => {
                    if phase == 0 {
                        0
                    } else {
                        3
                    }
                }
                "negative" => 0,
                "default" => 1,
                "positive" => {
                    if phase == 0 {
                        2
                    } else if phase == 1 {
                        0
                    } else {
                        1
                    }
                }
                _ => unreachable!(),
            };
            assert_eq!(credential.weight, expected);
            let request = SelectionRequest {
                provider: credential.provider.clone(),
                model: "weighted-model".into(),
                scope: ScopeSnapshot {
                    credentials: Some(Arc::new(HashSet::from([credential.id.clone()]))),
                    ..Default::default()
                },
                ..Default::default()
            };
            assert_eq!(
                fixture
                    .app
                    .scheduler
                    .acquire(&request, Instant::now())
                    .is_ok(),
                expected > 0
            );
        }
        for _ in 0..12 {
            let lease = fixture
                .app
                .scheduler
                .acquire(
                    &SelectionRequest {
                        provider: "openai-compatible-weighted".into(),
                        model: "weighted-model".into(),
                        ..Default::default()
                    },
                    Instant::now(),
                )
                .unwrap();
            assert!(lease.credential.weight > 0);
        }
    }
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn codex_api_key_defaults_publish_pro_without_oauth_configuration_updates() {
    let mut document = json!({"port":8317,"codex-api-key":[{"api-key":"fixture","base-url":"http://example.invalid/v1"}]});
    let fixture = Fixture::new(document.clone()).await;
    let api_key = fixture
        .app
        .scheduler
        .credentials()
        .into_iter()
        .next()
        .unwrap();
    let scope = ScopeSnapshot {
        credentials: Some(Arc::new(HashSet::from([api_key.id.clone()]))),
        ..Default::default()
    };
    let models = fixture.app.registry.available(&scope, Instant::now());
    let pro = fixture.app.catalogs.models("codex-pro");
    assert!(pro.iter().any(|model| model.support_configuration_update));
    assert_eq!(
        models
            .iter()
            .map(|model| model.id.clone())
            .collect::<HashSet<_>>(),
        pro.iter()
            .map(|model| model.id.clone())
            .collect::<HashSet<_>>()
    );
    assert!(
        models
            .iter()
            .all(|model| !model.support_configuration_update)
    );
    assert!(
        fixture
            .app
            .scheduler
            .acquire(
                &SelectionRequest {
                    provider: "codex".into(),
                    model: "gpt-6.2-astra".into(),
                    ..Default::default()
                },
                Instant::now()
            )
            .is_ok()
    );
    let (status, catalog) = fixture.call("/v1/models", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        catalog["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["id"] == "gpt-6.2-astra")
    );

    for plan in ["free", "pro"] {
        fixture
            .app
            .credentials
            .as_ref()
            .unwrap()
            .save_authoritative(
                "oauth.json",
                &json!({"type":"codex","access_token":"fixture-oauth","plan_type":plan}),
            )
            .await
            .unwrap();
        fixture.app.reload().await.unwrap();
        let oauth_scope = ScopeSnapshot {
            credentials: Some(Arc::new(HashSet::from([Arc::from("oauth.json")]))),
            ..Default::default()
        };
        let models = fixture.app.registry.available(&oauth_scope, Instant::now());
        let expected = fixture.app.catalogs.models(&format!("codex-{plan}"));
        assert_eq!(
            models
                .iter()
                .map(|model| model.id.clone())
                .collect::<HashSet<_>>(),
            expected
                .iter()
                .map(|model| model.id.clone())
                .collect::<HashSet<_>>()
        );
        for model in &models {
            assert_eq!(
                model.support_configuration_update,
                expected
                    .iter()
                    .find(|expected| expected.id == model.id)
                    .unwrap()
                    .support_configuration_update
            );
        }
    }
    document["codex-api-key"][0]["models"] =
        json!([{"name":"gpt-6.2-astra","support-configuration-update":true}]);
    fixture.reload(document).await;
    let models = fixture.app.registry.available(&scope, Instant::now());
    assert_eq!(models.len(), 1);
    assert!(models[0].support_configuration_update);
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn compat_catalogs_publish_group_and_alias_without_changing_the_route() {
    let mut document = json!({"port":8317,"openai-compatibility":[{
        "name":" Pair-Local ","base-url":"http://example.invalid/v1",
        "api-key-entries":[{"api-key":"fixture"}],
        "models":[{"name":"pair-native","alias":"pair-chat"}]
    }]});
    let fixture = Fixture::new(document.clone()).await;
    let (status, openai) = fixture.call("/v1/models", None).await;
    assert_eq!(status, StatusCode::OK);
    let created = openai["data"][0]["created"].as_i64().unwrap();
    assert!(created > 0);
    assert_eq!(
        openai,
        json!({"object":"list","data":[{
            "id":"pair-chat","object":"model","created":created,"owned_by":"Pair-Local"
        }]})
    );
    let (status, gemini) = fixture.call("/v1beta/models", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        gemini,
        json!({"models":[{
            "name":"models/pair-chat","displayName":"pair-chat","description":"pair-chat",
            "supportedGenerationMethods":["generateContent"]
        }]})
    );

    document["openai-compatibility"][0]["models"][0] = json!({
        "name":"pair-native","alias":"pair-chat","display-name":"  Pair Vision  ",
        "max-context-length":32768,"input-modalities":[" TEXT ","image","text"],
        "output-modalities":[" AUDIO ","text"]
    });
    fixture.reload(document).await;
    let (status, gemini) = fixture.call("/v1beta/models", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        gemini,
        json!({"models":[{
            "name":"models/pair-chat","displayName":"Pair Vision","description":"pair-chat",
            "supportedGenerationMethods":["generateContent"],"inputTokenLimit":32768,
            "supportedInputModalities":["text","image"],"supportedOutputModalities":["audio","text"]
        }]})
    );
    let route = fixture
        .app
        .registry
        .lookup_model_info("pair-chat", "openai-compatible-pair-local")
        .unwrap();
    assert_eq!(route.metadata["metadata_model_id"], "pair-native");
    assert_eq!(route.kind.as_ref(), "openai-compatibility");
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn unnamed_compat_group_and_forced_prefix_keep_original_display_fallbacks() {
    let fixture = Fixture::new(
        json!({"port":8317,"force-model-prefix":true,"openai-compatibility":[{
            "base-url":"http://example.invalid/v1","prefix":"team",
            "models":[{"name":"native","alias":"picture","display-name":" ","image":true},
                      {"name":"plain","alias":" "}]
        }]}),
    )
    .await;
    let (status, openai) = fixture.call("/v1/models", None).await;
    assert_eq!(status, StatusCode::OK);
    let created = openai["data"][0]["created"].as_i64().unwrap();
    for id in ["team/picture", "team/plain"] {
        assert!(openai["data"].as_array().unwrap().contains(&json!({
            "id":id,"object":"model","owned_by":"","created":created
        })));
        let (status, detail) = fixture.call(&format!("/v1beta/models/{id}"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            detail,
            json!({"name":format!("models/{id}"),"displayName":id.strip_prefix("team/").unwrap()})
        );
    }
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn duplicate_compat_names_keep_endpoint_options_after_reordering() {
    let (sender, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let mut upstream = Router::new();
    for endpoint in ["first", "second"] {
        let sender = sender.clone();
        upstream = upstream.route(&format!("/{endpoint}/chat/completions"), post(move |body: Bytes| {
            let sender = sender.clone();
            async move {
                sender.send((endpoint, serde_json::from_slice::<Value>(&body).unwrap())).unwrap();
                axum::Json(json!({"id":"chat-fixed","object":"chat.completion","model":"native",
                    "choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}))
            }
        }));
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let mut document = json!({"port":8317,"openai-compatibility":[
        {"name":"duplicate","base-url":format!("http://{address}/first"),"support-prompt-cache-key":false,
            "models":[{"name":"native","alias":"public-first","use-max-completion-tokens":false}]},
        {"name":"duplicate","base-url":format!("http://{address}/second"),"support-prompt-cache-key":true,
            "models":[{"name":"native","alias":"public-second","use-max-completion-tokens":true}]}
    ]});
    let fixture = Fixture::new(document.clone()).await;
    let ids: HashSet<_> = fixture
        .app
        .scheduler
        .credentials()
        .iter()
        .map(|auth| auth.id.clone())
        .collect();
    for reordered in [false, true] {
        if reordered {
            document["openai-compatibility"]
                .as_array_mut()
                .unwrap()
                .swap(0, 1);
            fixture.reload(document.clone()).await;
            assert_eq!(
                fixture
                    .app
                    .scheduler
                    .credentials()
                    .iter()
                    .map(|auth| auth.id.clone())
                    .collect::<HashSet<_>>(),
                ids
            );
        }
        for endpoint in ["first", "second"] {
            let (status, response) = fixture.call("/v1/chat/completions", Some(json!({
                "model":format!("public-{endpoint}"),"messages":[{"role":"user","content":"hello"}],
                "max_tokens":17,"prompt_cache_key":" explicit-key "
            }))).await;
            assert_eq!(status, StatusCode::OK, "{response}");
            let (actual_endpoint, wire) = requests.recv().await.unwrap();
            assert_eq!(actual_endpoint, endpoint);
            assert_eq!(wire["model"], "native");
            if endpoint == "second" {
                assert_eq!(wire["max_completion_tokens"], 17);
                assert!(wire.get("max_tokens").is_none());
                assert_eq!(wire["prompt_cache_key"], "explicit-key");
            } else {
                assert_eq!(wire["max_tokens"], 17);
                assert!(wire.get("max_completion_tokens").is_none());
                assert_eq!(wire["prompt_cache_key"], " explicit-key ");
            }
        }
    }
    fixture.app.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn configured_compat_images_and_modalities_reach_media_and_codex_consumers() {
    let (sender, mut images) = tokio::sync::mpsc::unbounded_channel();
    let upstream = Router::new().route(
        "/v1/images/generations",
        post(move |body: Bytes| {
            let sender = sender.clone();
            async move {
                sender
                    .send(serde_json::from_slice::<Value>(&body).unwrap())
                    .unwrap();
                axum::Json(json!({"created":1,"data":[{"b64_json":"aW1hZ2U="}]}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let mut document = json!({"port":8317,"openai-compatibility":[
        {"name":"named","base-url":format!("http://{address}/v1"),"models":[
            {"name":"upstream-named","alias":"render-named","image":true},
            {"name":"gpt-6.2-sol","input-modalities":[" TEXT ","text"]},
            {"name":"unknown-custom","alias":"custom","input-modalities":["text"]}
        ]},
        {"base-url":format!("http://{address}/v1"),"models":[
            {"name":"upstream-default","alias":"render-default","image":true},
            {"name":"gpt-6.2-sol","alias":"text-alias","input-modalities":["text"]}
        ]}
    ]});
    let fixture = Fixture::new(document.clone()).await;
    for (alias, upstream) in [
        ("render-named", "upstream-named"),
        ("render-default", "upstream-default"),
    ] {
        let (status, response) = fixture
            .call(
                "/v1/images/generations",
                Some(json!({"model":alias,"prompt":"draw"})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{response}");
        assert_eq!(response["data"][0]["b64_json"], "aW1hZ2U=");
        assert_eq!(images.recv().await.unwrap()["model"], upstream);
    }
    for expanded in [false, true] {
        if expanded {
            document["openai-compatibility"][0]["models"][1]["input-modalities"] =
                json!(["text", "image"]);
            fixture.reload(document.clone()).await;
        }
        let (status, catalog) = fixture.call("/v1/models?client_version=cpa", None).await;
        assert_eq!(status, StatusCode::OK);
        let models = catalog["models"].as_array().unwrap();
        for id in ["gpt-6.2-sol", "custom", "text-alias"] {
            let model = models.iter().find(|model| model["slug"] == id).unwrap();
            let expected = if expanded && id == "gpt-6.2-sol" {
                json!(["text", "image"])
            } else {
                json!(["text"])
            };
            assert_eq!(model["input_modalities"], expected, "{id}");
            if expected == json!(["text"]) {
                assert!(
                    model.get("supports_image_detail_original").is_none(),
                    "{id}"
                );
            }
        }
    }
    fixture.app.shutdown().await.unwrap();
    server.abort();
}
