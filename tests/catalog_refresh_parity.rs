use axum::{
    Router,
    body::{Body, to_bytes},
};
use http::{Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{AttemptOutcome, SelectionRequest},
    http::{
        legacy::{LegacyOperation, ReadOperations},
        public::{auxiliary, inference, state::PublicState},
    },
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
    },
};
use serde_json::{Value, json};
use std::{
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

async fn open(root: &std::path::Path, source: &str, extra: Value) -> Arc<Application> {
    let auth_dir = root.join("auth");
    std::fs::create_dir_all(&auth_dir).unwrap();
    std::fs::write(
        auth_dir.join("claude.json"),
        json!({"type":"claude", "access_token":"fixture-token"}).to_string(),
    )
    .unwrap();
    std::fs::write(
        auth_dir.join("explicit.json"),
        json!({"type":"claude", "access_token":"fixture-token", "models":["pinned-model"]})
            .to_string(),
    )
    .unwrap();
    let config_path = root.join("config.yaml");
    let mut config = json!({
        "port":8317, "auth-dir":auth_dir, "proxy-url":"http://127.0.0.1:1",
        "models":{"catalog":source},
        "claude-api-key":[{"api-key":"explicit-fixture-key","models":[{"name":"pinned-model"}]}],
        "remote-management":{"disable-control-panel":true}
    });
    config
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let bytes = serde_json::to_vec(&config).unwrap();
    std::fs::write(&config_path, &bytes).unwrap();
    Application::open(
        Config::parse_yaml(&bytes).unwrap(),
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
    .unwrap()
}

async fn refresh(app: &Arc<Application>) -> Value {
    let response = ReadOperations::new(app.clone())
        .handle(
            LegacyOperation::RefreshModelDefinitions,
            Request::post("/v8/management/models/refresh")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let value: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!(status, StatusCode::OK, "{value}");
    value
}

async fn public_catalog(app: &Arc<Application>, uri: &str) -> Value {
    let state = Arc::new(PublicState {
        coordinator: app.coordinator.clone(),
        logger: app.logger.clone(),
        config: app.config.clone(),
        catalogs: app.catalogs.clone(),
        home: None,
        plugins: app.plugins.clone(),
    });
    let router: Router =
        inference::routes(state.clone()).merge(auxiliary::routes(state, app.tunnel.clone()));
    let response = router
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap()
}

async fn public_models(app: &Arc<Application>) -> Vec<String> {
    let value = public_catalog(app, "/v1/models").await;
    let mut ids: Vec<String> = value["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|model| model["id"].as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn refresh_updates_active_public_models_and_preserves_explicit_models() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("models.json");
    std::fs::write(
        &source,
        r#"{"claude":[{"id":"first-model","object":"model","owned_by":"anthropic"}]}"#,
    )
    .unwrap();
    let app = open(root.path(), source.to_str().unwrap(), json!({})).await;
    refresh(&app).await;
    assert_eq!(public_models(&app).await, ["first-model", "pinned-model"]);
    let before = app.scheduler.credential("claude.json").unwrap();
    std::fs::write(
        &source,
        r#"{"claude":[{"id":"replacement-model","object":"model","owned_by":"anthropic"}]}"#,
    )
    .unwrap();
    refresh(&app).await;
    assert_eq!(
        public_models(&app).await,
        ["pinned-model", "replacement-model"]
    );
    let after = app.scheduler.credential("claude.json").unwrap();
    assert_eq!(after.credential_version, before.credential_version);
    assert_eq!(after.registration_epoch, before.registration_epoch);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn clearing_catalog_sources_automatically_restores_embedded_models_and_templates() {
    let root = tempfile::tempdir().unwrap();
    let auth_dir = root.path().join("auth");
    std::fs::create_dir_all(&auth_dir).unwrap();
    std::fs::write(
        auth_dir.join("devin.json"),
        json!({"type":"devin", "session_token":"fixture-token", "prefix":"devin"}).to_string(),
    )
    .unwrap();
    let app = open(root.path(), "", json!({})).await;
    let embedded_models = public_models(&app).await;
    let embedded_codex = public_catalog(&app, "/v1/models?client_version=cpa").await;
    let embedded_instructions = embedded_codex["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|model| model["slug"] == "pinned-model")
        .unwrap()["base_instructions"]
        .clone();
    assert!(embedded_models.iter().any(|id| id.starts_with("devin/")));

    let general_source = root.path().join("models.json");
    std::fs::write(
        &general_source,
        json!({"claude":[{"id":"custom-claude"}]}).to_string(),
    )
    .unwrap();
    let codex_source = root.path().join("codex.json");
    let mut codex: Value = serde_json::from_slice(include_bytes!(
        "../src/registry/models/codex_client_models.json"
    ))
    .unwrap();
    let mut template = codex["models"][0].clone();
    template["slug"] = json!("pinned-model");
    template["base_instructions"] = json!("custom-codex-instructions");
    codex["models"] = json!([template]);
    std::fs::write(&codex_source, codex.to_string()).unwrap();
    let devin_source = root.path().join("devin.json");
    std::fs::write(
        &devin_source,
        json!({"devin":[{"id":"custom-devin"}]}).to_string(),
    )
    .unwrap();
    let mut config: Value =
        serde_json::from_slice(&std::fs::read(root.path().join("config.yaml")).unwrap()).unwrap();
    config["models"] = json!({
        "catalog":general_source, "codex-catalog":codex_source, "devin-catalog":devin_source
    });
    app.management_commit_config(None, &serde_json::to_vec(&config).unwrap())
        .await
        .unwrap();
    app.reload().await.unwrap();
    refresh(&app).await;
    let custom_models = public_models(&app).await;
    assert!(custom_models.iter().any(|id| id == "custom-claude"));
    assert!(custom_models.iter().any(|id| id == "devin/custom-devin"));
    let custom_codex = public_catalog(&app, "/v1/models?client_version=cpa").await;
    assert_eq!(
        custom_codex["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|model| model["slug"] == "pinned-model")
            .unwrap()["base_instructions"],
        "custom-codex-instructions"
    );

    config["models"] = json!({});
    app.management_commit_config(None, &serde_json::to_vec(&config).unwrap())
        .await
        .unwrap();
    app.reload().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let models = public_models(&app).await;
            let codex = public_catalog(&app, "/v1/models?client_version=cpa").await;
            let instructions = &codex["models"]
                .as_array()
                .unwrap()
                .iter()
                .find(|model| model["slug"] == "pinned-model")
                .unwrap()["base_instructions"];
            if models == embedded_models && instructions == &embedded_instructions {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("clearing source overrides must restore live embedded catalogs without manual refresh");
    let result = refresh(&app).await;
    for key in ["catalog", "codex-catalog", "devin-catalog"] {
        assert_eq!(result["catalogs"][key]["source"], "embed");
        assert_eq!(result["catalogs"][key]["skipped"], true);
        assert_eq!(result["catalogs"][key]["refreshed"], false);
    }
    assert_eq!(public_models(&app).await, embedded_models);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn config_source_change_cancels_in_progress_catalog_publication() {
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source_a = format!("http://{}/models.json", listener.local_addr().unwrap());
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        entered.send(()).unwrap();
        released.await.unwrap();
        let body =
            r#"{"claude":[{"id":"obsolete-model","object":"model","owned_by":"anthropic"}]}"#;
        let _ = socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await;
    });
    let app = open(root.path(), "", json!({})).await;
    let mut config: Value =
        serde_json::from_slice(&std::fs::read(root.path().join("config.yaml")).unwrap()).unwrap();
    config["proxy-url"] = json!("direct");
    config["models"]["catalog"] = json!(source_a);
    app.management_commit_config(None, &serde_json::to_vec(&config).unwrap())
        .await
        .unwrap();
    app.reload().await.unwrap();
    ready.await.unwrap();
    let source_b = root.path().join("b.json");
    std::fs::write(
        &source_b,
        r#"{"claude":[{"id":"current-model","object":"model","owned_by":"anthropic"}]}"#,
    )
    .unwrap();
    config["models"]["catalog"] = json!(source_b);
    app.management_commit_config(None, &serde_json::to_vec(&config).unwrap())
        .await
        .unwrap();
    app.reload().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), refresh(&app))
        .await
        .unwrap();
    assert_eq!(public_models(&app).await, ["current-model", "pinned-model"]);
    release.send(()).unwrap();
    peer.await.unwrap();
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn catalog_refresh_prunes_removed_model_cooldowns_but_preserves_surviving_and_credential_quota()
 {
    for credential_scoped in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("models.json");
        let initial = json!({"claude":[{"id":"removed"},{"id":"surviving"}]});
        std::fs::write(&source, initial.to_string()).unwrap();
        let app = open(root.path(), source.to_str().unwrap(), json!({})).await;
        refresh(&app).await;
        let before = app.scheduler.credential("claude.json").unwrap();
        let now = Instant::now();
        for model in ["removed", "surviving"] {
            let lease = app
                .scheduler
                .acquire(
                    &SelectionRequest {
                        provider: "claude".into(),
                        model: model.into(),
                        pinned: Some("claude.json".into()),
                        ..Default::default()
                    },
                    now,
                )
                .unwrap();
            app.scheduler.complete_at(
                lease,
                AttemptOutcome {
                    status: Some(429),
                    retry_after: Some(Duration::from_secs(300)),
                    credential_scoped: credential_scoped && model == "surviving",
                    ..Default::default()
                },
                now,
            );
        }
        let durable = app.scheduler.cooldown_state(now, chrono::Utc::now());
        std::fs::write(&source, json!({"claude":[{"id":"surviving"}]}).to_string()).unwrap();
        refresh(&app).await;
        assert!(
            !app.scheduler
                .cooldowns(now)
                .iter()
                .any(|record| record.model.as_ref() == "removed")
        );
        std::fs::write(&source, initial.to_string()).unwrap();
        refresh(&app).await;
        app.scheduler
            .restore_cooldown_state(&durable, now, chrono::Utc::now())
            .unwrap();
        assert!(
            !app.scheduler
                .cooldowns(now)
                .iter()
                .any(|record| record.model.as_ref() == "removed")
        );
        assert_eq!(
            public_models(&app).await,
            ["pinned-model", "removed", "surviving"]
        );
        for model in ["removed", "surviving"] {
            let selected = app.scheduler.acquire(
                &SelectionRequest {
                    provider: "claude".into(),
                    model: model.into(),
                    pinned: Some("claude.json".into()),
                    ..Default::default()
                },
                now,
            );
            assert_eq!(selected.is_ok(), model == "removed" && !credential_scoped);
        }
        let after = app.scheduler.credential("claude.json").unwrap();
        assert_eq!(after.credential_version, before.credential_version);
        assert_eq!(after.registration_epoch, before.registration_epoch);
        app.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn config_reload_preserves_cooldown_reachable_only_through_alias() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("models.json");
    std::fs::write(&source, json!({"claude":[{"id":"native"}]}).to_string()).unwrap();
    let app = open(
        root.path(),
        source.to_str().unwrap(),
        json!({
            "oauth-model-alias":{"claude":[{"name":"native","alias":"public","fork":true}]}
        }),
    )
    .await;
    refresh(&app).await;
    let now = Instant::now();
    let lease = app
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "claude".into(),
                model: "native".into(),
                pinned: Some("claude.json".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    app.scheduler.complete_at(
        lease,
        AttemptOutcome {
            status: Some(429),
            retry_after: Some(Duration::from_secs(300)),
            ..Default::default()
        },
        now,
    );
    let mut config: Value =
        serde_json::from_slice(&std::fs::read(root.path().join("config.yaml")).unwrap()).unwrap();
    config["oauth-model-alias"]["claude"][0]["fork"] = json!(false);
    app.management_commit_config(None, &serde_json::to_vec(&config).unwrap())
        .await
        .unwrap();
    app.reload().await.unwrap();
    assert_eq!(public_models(&app).await, ["pinned-model", "public"]);
    assert!(
        app.scheduler
            .cooldowns(now)
            .iter()
            .any(|record| record.model.as_ref() == "native")
    );
    config["oauth-model-alias"] = json!({});
    app.management_commit_config(None, &serde_json::to_vec(&config).unwrap())
        .await
        .unwrap();
    app.reload().await.unwrap();
    assert!(
        app.scheduler
            .acquire(
                &SelectionRequest {
                    provider: "claude".into(),
                    model: "native".into(),
                    pinned: Some("claude.json".into()),
                    ..Default::default()
                },
                now
            )
            .is_err()
    );
    config["oauth-excluded-models"] = json!({"claude":["native"]});
    app.management_commit_config(None, &serde_json::to_vec(&config).unwrap())
        .await
        .unwrap();
    app.reload().await.unwrap();
    assert_eq!(public_models(&app).await, ["pinned-model"]);
    config["oauth-excluded-models"] = json!({});
    app.management_commit_config(None, &serde_json::to_vec(&config).unwrap())
        .await
        .unwrap();
    app.reload().await.unwrap();
    assert!(
        app.scheduler
            .acquire(
                &SelectionRequest {
                    provider: "claude".into(),
                    model: "native".into(),
                    pinned: Some("claude.json".into()),
                    ..Default::default()
                },
                now
            )
            .is_ok()
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn codex_plan_catalogs_follow_normalized_plan_and_pro_default() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("models.json");
    std::fs::write(
        &source,
        json!({
            "codex-free":[{"id":"free-model"}],
            "codex-plus":[{"id":"plus-model"}],
            "codex-team":[{"id":"team-model"}],
            "codex-pro":[{"id":"pro-model"}]
        })
        .to_string(),
    )
    .unwrap();
    let auth = root.path().join("auth");
    std::fs::create_dir(&auth).unwrap();
    let cases = [
        ("missing", None, "pro-model"),
        ("unknown", Some("future-plan"), "pro-model"),
        ("enterprise", Some("enterprise"), "pro-model"),
        ("pro", Some(" PRO "), "pro-model"),
        ("plus", Some(" Plus "), "plus-model"),
        ("team", Some("team"), "team-model"),
        ("business", Some("business"), "team-model"),
        ("go", Some(" GO "), "team-model"),
        ("free", Some("free"), "free-model"),
    ];
    for (name, plan, _) in cases {
        let mut credential = json!({"type":"codex", "access_token":"fixture-token"});
        if let Some(plan) = plan {
            credential["plan_type"] = json!(plan);
        }
        std::fs::write(auth.join(format!("{name}.json")), credential.to_string()).unwrap();
    }
    let token_cases = [
        ("invalid-jwt", "invalid", "free-model"),
        ("blank-jwt", "   ", "pro-model"),
        (
            "plus-jwt",
            "e30.eyJodHRwczovL2FwaS5vcGVuYWkuY29tL2F1dGgiOnsiY2hhdGdwdF9wbGFuX3R5cGUiOiJwbHVzIn19.sig",
            "plus-model",
        ),
        (
            "two-part-jwt",
            "e30.eyJodHRwczovL2FwaS5vcGVuYWkuY29tL2F1dGgiOnsiY2hhdGdwdF9wbGFuX3R5cGUiOiJwbHVzIn19",
            "free-model",
        ),
        (
            "padded-jwt",
            "e30.eyJodHRwczovL2FwaS5vcGVuYWkuY29tL2F1dGgiOnsiY2hhdGdwdF9wbGFuX3R5cGUiOiJwcm8ifX0=.sig",
            "pro-model",
        ),
        (
            "empty-plan-jwt",
            "e30.eyJodHRwczovL2FwaS5vcGVuYWkuY29tL2F1dGgiOnsiY2hhdGdwdF9wbGFuX3R5cGUiOiIgIn19.sig",
            "free-model",
        ),
    ];
    for (name, token, _) in token_cases {
        std::fs::write(
            auth.join(format!("{name}.json")),
            json!({"type":"codex", "access_token":"fixture-token", "id_token":token}).to_string(),
        )
        .unwrap();
    }
    let app = open(
        root.path(),
        source.to_str().unwrap(),
        json!({"claude-api-key":[]}),
    )
    .await;
    refresh(&app).await;
    for (name, _, expected) in cases {
        let credential = app.scheduler.credential(&format!("{name}.json")).unwrap();
        assert_eq!(
            credential
                .models
                .iter()
                .map(|id| id.as_ref())
                .filter(|id| id.ends_with("-model"))
                .collect::<Vec<_>>(),
            [expected],
            "{name}"
        );
    }
    for (name, _, expected) in token_cases {
        let credential = app.scheduler.credential(&format!("{name}.json")).unwrap();
        assert_eq!(
            credential
                .models
                .iter()
                .map(|id| id.as_ref())
                .filter(|id| id.ends_with("-model"))
                .collect::<Vec<_>>(),
            [expected],
            "{name}"
        );
    }
    assert_eq!(
        public_models(&app)
            .await
            .into_iter()
            .filter(|id| id.ends_with("-model"))
            .collect::<Vec<_>>(),
        ["free-model", "plus-model", "pro-model", "team-model"]
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn codex_exclusions_use_provider_across_plan_catalogs() {
    use oxyproxy_api::{
        http::legacy::{ManagementAuth, ManagementAuthConfig},
        runtime::{http::router, redis_output::RedisOutput, usage_output::UsageOutput},
    };
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("models.json");
    std::fs::write(
        &source,
        json!({"codex-free":[{"id":"free-model"}],
        "codex-plus":[{"id":"plus-model"}]})
        .to_string(),
    )
    .unwrap();
    let app = open(root.path(), source.to_str().unwrap(), json!({})).await;
    let output = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let router = router(
        app.clone(),
        output,
        None,
        Some("model-rules-fixture".into()),
    )
    .await
    .unwrap();
    let call = |method: &str, uri: String, body: Value| {
        let router = router.clone();
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .header("authorization", "Bearer model-rules-fixture")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        request.extensions_mut().insert(axum::extract::ConnectInfo(
            "127.0.0.1:33221".parse::<std::net::SocketAddr>().unwrap(),
        ));
        async move {
            let response = router.oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 1 << 20).await.unwrap())
                .unwrap()
        }
    };
    call(
        "PUT",
        "/v8/management/config/oauth/excluded-models".into(),
        json!({"codex":["*-model"]}),
    )
    .await;
    for (plan, model) in [("free", "free-model"), ("plus", "plus-model")] {
        let path = root.path().join("auth").join(format!("{plan}.json"));
        for (rules, expected) in [
            (json!([]), false),
            (json!(["unrelated"]), true),
            (json!([]), false),
        ] {
            std::fs::write(
                &path,
                json!({"type":"codex", "access_token":"fixture-token",
                "plan_type":plan, "excluded_models":rules})
                .to_string(),
            )
            .unwrap();
            app.reload().await.unwrap();
            refresh(&app).await;
            let models = call(
                "GET",
                format!("/v8/management/credentials/models?name={plan}.json"),
                Value::Null,
            )
            .await;
            let ids: Vec<_> = models["models"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["id"].as_str().unwrap().to_owned())
                .collect();
            assert_eq!(ids.contains(&model.to_owned()), expected);
            assert_eq!(
                public_models(&app).await.contains(&model.to_owned()),
                expected
            );
            assert_eq!(
                app.scheduler
                    .credential(&format!("{plan}.json"))
                    .unwrap()
                    .models
                    .iter()
                    .any(|id| id.as_ref() == model),
                expected
            );
        }
    }
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn plugin_model_failure_preserves_registration_and_refreshes_later_credentials() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    let failure = root.path().join("fail-models");
    let source = include_str!("fixtures/compat/legacy_read_operations/native.c")
        .replace("WorkBuddy", "claude")
        .replace(r#"{\"id\":\"plugin-static-model\",\"object\":\"model\",\"owned_by\":\"fixture\"}"#, "")
        .replace(" return 1;", &format!(r#"
 if(!strcmp(method,"model.for_auth")){{
   char *input=calloc(len+1,1);if(!input)return 1;memcpy(input,request,len);
   FILE *failure=fopen({},"r");
   int updating=failure!=NULL;
   int reject=updating&&strstr(input,"claude.json");
   int explicit_models=strstr(input,"explicit.json")!=NULL;
   if(failure)fclose(failure);free(input);
   if(reject)return reply(out,"{{\"ok\":false,\"error\":{{\"code\":\"catalog_failed\",\"message\":\"fixture model failure\"}}}}");
   if(explicit_models)return reply(out,"{{\"ok\":true,\"result\":{{\"Models\":[{{\"id\":\"pinned-model\"}}]}}}}");
   FILE *catalog=fopen({},"r");if(!catalog)return 1;
   char data[4096]={{0}};fread(data,1,sizeof(data)-1,catalog);fclose(catalog);
   char *models=strchr(data,'['),*end=strrchr(data,']');if(!models||!end)return 1;end[1]=0;
   char response[8192];snprintf(response,sizeof(response),"{{\"ok\":true,\"result\":{{\"Models\":%s}}}}",models);
   return reply(out,response);
 }}
 return 1;"#, serde_json::to_string(&failure.to_str().unwrap()).unwrap(), serde_json::to_string(&root.path().join("models.json").to_str().unwrap()).unwrap()));
    let c = root.path().join("models.c");
    std::fs::write(&c, format!("#include <stdio.h>\n{source}")).unwrap();
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg(&c)
        .arg("-o")
        .arg(plugins.join(format!("models-v1.0.0.{}", std::env::consts::DLL_EXTENSION)))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let auth = root.path().join("auth");
    std::fs::create_dir(&auth).unwrap();
    std::fs::write(
        auth.join("z-healthy.json"),
        json!({"type":"claude","access_token":"fixture-token"}).to_string(),
    )
    .unwrap();
    let catalog = root.path().join("models.json");
    std::fs::write(&catalog, json!({"claude":[{"id":"first"}]}).to_string()).unwrap();
    let app = open(
        root.path(),
        catalog.to_str().unwrap(),
        json!({
            "claude-api-key": [],
            "plugins":{"enabled":true,"dir":plugins,"configs":{"models":{"enabled":true}}}
        }),
    )
    .await;
    refresh(&app).await;
    let failed = app.scheduler.credential("claude.json").unwrap();
    let healthy = app.scheduler.credential("z-healthy.json").unwrap();
    let now = Instant::now();
    let lease = app
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "claude".into(),
                model: "first".into(),
                pinned: Some("z-healthy.json".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    app.scheduler.complete_at(
        lease,
        AttemptOutcome {
            status: Some(401),
            retry_after: Some(Duration::from_secs(300)),
            credential_scoped: true,
            ..Default::default()
        },
        now,
    );
    std::fs::write(failure, "fail").unwrap();
    std::fs::write(
        &catalog,
        json!({"claude":[{"id":"replacement"}]}).to_string(),
    )
    .unwrap();
    let response = ReadOperations::new(app.clone())
        .handle(
            LegacyOperation::RefreshModelDefinitions,
            Request::post("/v8/management/models/refresh")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        app.scheduler.credential("claude.json").unwrap().generation,
        failed.generation
    );
    let updated = app.scheduler.credential("z-healthy.json").unwrap();
    assert!(updated.generation > healthy.generation);
    assert_eq!(updated.registration_epoch, healthy.registration_epoch);
    assert_eq!(updated.credential_version, healthy.credential_version);
    let (_, models) = app
        .registry
        .models_for_credential("z-healthy.json")
        .unwrap();
    assert_eq!(
        models
            .iter()
            .map(|model| model.id.as_ref())
            .collect::<Vec<_>>(),
        ["replacement"]
    );
    assert_eq!(public_models(&app).await, ["first", "pinned-model"]);
    std::fs::remove_file(root.path().join("fail-models")).unwrap();
    let response = ReadOperations::new(app.clone())
        .handle(
            LegacyOperation::RefreshModelDefinitions,
            Request::post("/v8/management/models/refresh")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let recovered = app.scheduler.credential("claude.json").unwrap();
    assert!(recovered.generation > failed.generation);
    assert_eq!(public_models(&app).await, ["pinned-model", "replacement"]);
    app.shutdown().await.unwrap();
}
