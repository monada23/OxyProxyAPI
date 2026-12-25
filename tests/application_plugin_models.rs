use axum::{
    Router,
    body::{Body, to_bytes},
    routing::post,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use http::{Method, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{AttemptOutcome, ExecutionRequest, RequestContext, ScopeSnapshot, SelectionRequest},
    http::legacy::{LegacyOperation, ReadOperations, auth_operations::AuthOperations},
    http::public::{auxiliary, inference, state::PublicState},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

fn install(
    root: &Path,
    id: &str,
    mut caps: Value,
    provider: &str,
    catalogs: Value,
    per_auth: Value,
    auth_ids: Value,
    parsed: Value,
) {
    let plugins = root.join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    let payload = json!({"id":"fixture","object":"chat.completion","model":"fixture","choices":[{"index":0,"message":{"role":"assistant","content":id},"finish_reason":"stop"}]}).to_string();
    let route = caps
        .as_object_mut()
        .unwrap()
        .remove("fixture_route")
        .unwrap_or_else(|| json!({"Handled":false}));
    let fail_first = caps
        .as_object_mut()
        .unwrap()
        .remove("fixture_fail_first")
        .and_then(|value| value.as_bool())
        .unwrap_or(false);
    let auth_gate = caps
        .as_object_mut()
        .unwrap()
        .remove("fixture_auth_gate")
        .and_then(|value| value.as_i64())
        .unwrap_or(-1);
    let auth_parse_gate = caps
        .as_object_mut()
        .unwrap()
        .remove("fixture_auth_parse_gate")
        .and_then(|value| value.as_i64())
        .unwrap_or(-1);
    let auth_retry = caps
        .as_object_mut()
        .unwrap()
        .remove("fixture_auth_retry")
        .unwrap_or_else(|| per_auth.clone());
    let auth_parse_second = caps
        .as_object_mut()
        .unwrap()
        .remove("fixture_auth_parse_second")
        .unwrap_or_else(|| parsed.clone());
    let auth_parse_third = caps
        .as_object_mut()
        .unwrap()
        .remove("fixture_auth_parse_third")
        .unwrap_or_else(|| auth_parse_second.clone());
    let values = [
        (
            "REGISTRATION",
            json!({"ok":true,"result":{"schema_version":11,"metadata":{"Name":id,"Version":"1.0.0","Author":"fixture","GitHubRepository":"https://example.invalid/fixture"},"capabilities":caps}}),
        ),
        (
            "IDENTIFIER",
            json!({"ok":true,"result":{"identifier":provider}}),
        ),
        ("CATALOG", json!({"ok":true,"result":catalogs})),
        ("AUTH_MODELS", per_auth),
        ("AUTH_MODELS_RETRY", auth_retry),
        ("AUTH_IDENTIFIERS", json!({"ok":true,"result":auth_ids})),
        ("AUTH_PARSE", json!({"ok":true,"result":parsed})),
        (
            "AUTH_PARSE_SECOND",
            json!({"ok":true,"result":auth_parse_second}),
        ),
        (
            "AUTH_PARSE_THIRD",
            json!({"ok":true,"result":auth_parse_third}),
        ),
        ("ROUTE", json!({"ok":true,"result":route})),
    ];
    let mut source = format!(
        "#define FAIL_FIRST {}\n#define EXECUTION_PAYLOAD {}\n#define STREAM_PAYLOAD {}\n",
        u8::from(fail_first),
        serde_json::to_string(&STANDARD.encode(&payload)).unwrap(),
        serde_json::to_string(&STANDARD.encode(format!("data: {}\n\ndata: [DONE]\n\n", json!({"id":"fixture","object":"chat.completion.chunk","model":"fixture","choices":[{"index":0,"delta":{"content":id},"finish_reason":"stop"}]})))).unwrap(),
    );
    source.push_str(&format!(
        "#define AUTH_GATE {auth_gate}\n#define AUTH_PARSE_GATE {auth_parse_gate}\n"
    ));
    for (name, value) in values {
        source.push_str(&format!(
            "#define {name} {}\n",
            serde_json::to_string(&value.to_string()).unwrap()
        ));
    }
    source.push_str(include_str!("fixtures/compat/application_plugin_models.c"));
    let path = root.join(format!("{id}.c"));
    std::fs::write(&path, source).unwrap();
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg(path)
        .arg("-o")
        .arg(plugins.join(format!("{id}-v1.0.0.{}", std::env::consts::DLL_EXTENSION)))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn executor(scope: Option<&str>, auth: bool, model_provider: bool) -> Value {
    let mut caps = json!({"executor":true,"executor_input_formats":["openai"],"executor_output_formats":["openai"],"auth_provider":auth});
    caps[if model_provider {
        "model_provider"
    } else {
        "model_registrar"
    }] = json!(true);
    if let Some(scope) = scope {
        caps["executor_model_scope"] = json!(scope);
    }
    caps
}

async fn open(root: &Path, configs: Value, extra: Value) -> Arc<Application> {
    let auth_dir = root.join("auth");
    std::fs::create_dir_all(&auth_dir).unwrap();
    let config_path = root.join("config.yaml");
    let mut value = json!({"port":8317,"auth-dir":auth_dir,"proxy-url":"http://127.0.0.1:1","remote-management":{"disable-control-panel":true},"plugins":{"enabled":true,"dir":root.join("plugins"),"configs":configs}});
    value
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let bytes = serde_json::to_vec(&value).unwrap();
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

async fn refresh_catalog(app: &Arc<Application>) -> Value {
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

async fn credential_timestamps(
    app: &Arc<Application>,
    id: &str,
) -> (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>) {
    let response = AuthOperations::new(app.clone())
        .handle(
            LegacyOperation::ListAuthFiles,
            Request::get("/v8/management/credentials")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    let credential = value["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|credential| credential["id"] == id)
        .unwrap();
    (
        credential["created_at"].as_str().unwrap().parse().unwrap(),
        credential["updated_at"].as_str().unwrap().parse().unwrap(),
    )
}

async fn models(app: &Arc<Application>) -> Vec<String> {
    let state = Arc::new(PublicState {
        coordinator: app.coordinator.clone(),
        logger: app.logger.clone(),
        config: app.config.clone(),
        catalogs: app.catalogs.clone(),
        home: None,
        plugins: app.plugins.clone(),
    });
    let router =
        inference::routes(state.clone()).merge(auxiliary::routes(state, app.tunnel.clone()));
    let response = router
        .oneshot(Request::get("/v1/models").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    let mut ids: Vec<_> = value["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["id"].as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    ids
}

async fn execute(app: &Application, model: &str, plugin: Option<&str>) -> (String, Value) {
    let body =
        serde_json::to_vec(&json!({"model":model,"messages":[{"role":"user","content":"hello"}]}))
            .unwrap();
    let request = ExecutionRequest {
        model: Arc::from(model),
        payload: body.clone().into(),
        original_payload: body.into(),
        source_format: Arc::from("openai"),
        response_format: Arc::from("openai"),
        stream: false,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/chat/completions"),
        headers: Default::default(),
        query: Vec::new(),
        metadata: plugin
            .map(|plugin| BTreeMap::from([("executor_plugin_id".into(), json!(plugin))]))
            .unwrap_or_default(),
        proxy_override: Some(Arc::from("direct")),
    };
    let context = Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("plugin-models"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: Default::default(),
        requested_model: Arc::from(model),
        source_format: Arc::from("openai"),
        target_format: Arc::from("openai"),
        route: Arc::from("/v1/chat/completions"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from("fixture"),
        client_key_hash: None,
        request_capture: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
    });
    let response = app
        .coordinator
        .execute(request, context, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    let captured = response
        .headers
        .get("x-fixture-request")
        .map(|value| {
            serde_json::from_slice::<Value>(&STANDARD.decode(value.as_bytes()).unwrap()).unwrap()
        })
        .unwrap_or(Value::Null);
    let value: Value =
        serde_json::from_slice(&to_bytes(response.body, 1 << 20).await.unwrap()).unwrap();
    app.tasks.join().await.unwrap();
    (
        value["choices"][0]["message"]["content"]
            .as_str()
            .unwrap()
            .to_owned(),
        captured,
    )
}

#[tokio::test]
async fn static_ownership_priority_catalog_provider_and_explicit_binding() {
    let root = tempfile::tempdir().unwrap();
    for (id, provider, names) in [
        ("high", "registered", vec!["shared", "high-only"]),
        ("low", "registered", vec!["shared", "low-only"]),
        ("other", "other", vec!["shared", "other-only"]),
    ] {
        install(
            root.path(),
            id,
            executor(
                if id == "high" { None } else { Some("static") },
                false,
                true,
            ),
            "fallback",
            json!({"provider":provider,"models":names.into_iter().map(|id| json!({"ID":id,"UserDefined":id=="high-only"})).collect::<Vec<_>>()}),
            json!({"ok":false,"error":{"message":"static provider must not run per-auth"}}),
            json!({}),
            json!({"Handled":false}),
        );
    }
    let app = open(root.path(), json!({"high":{"enabled":true,"priority":20},"low":{"enabled":true,"priority":10},"other":{"enabled":true}}), json!({})).await;
    assert_eq!(models(&app).await, ["high-only", "other-only", "shared"]);
    let published = app
        .registry
        .available(&ScopeSnapshot::default(), Instant::now());
    assert!(
        published
            .iter()
            .find(|model| model.id.as_ref() == "high-only")
            .unwrap()
            .user_defined
    );
    assert_eq!(app.scheduler.credentials().len(), 2);
    let redis = Arc::new(oxyproxy_api::runtime::redis_output::RedisOutput::new(
        app.config.clone(),
        oxyproxy_api::http::legacy::ManagementAuth::new(Default::default()),
        Default::default(),
    ));
    let router = oxyproxy_api::runtime::http::router(
        app.clone(),
        redis,
        None,
        Some("management-secret".into()),
    )
    .await
    .unwrap();
    let response = router
        .oneshot(
            Request::get("/v8/management/routing/model-definitions/registered")
                .header("Authorization", "Bearer management-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let definitions: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    let mut catalog: Vec<_> = definitions["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|model| model["id"].as_str().unwrap())
        .collect();
    catalog.sort();
    assert_eq!(catalog, ["high-only", "shared"]);
    assert!(
        app.scheduler
            .credentials()
            .iter()
            .all(|credential| credential.provider.as_ref() != "fallback")
    );
    for model in ["shared", "high-only"] {
        assert_eq!(execute(&app, model, None).await.0, "high");
    }
    assert_eq!(execute(&app, "other-only", None).await.0, "other");
    let (owner, wire) = execute(&app, "shared", Some("low")).await;
    assert_eq!(owner, "low");
    assert_eq!(wire["AuthID"], "");
    assert_eq!(wire["AuthProvider"], "");
    assert_eq!(wire["StorageJSON"], Value::Null);
    assert_eq!(wire["AuthMetadata"], Value::Null);
    assert_eq!(wire["AuthAttributes"], Value::Null);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn first_per_auth_winner_filters_aliases_and_prefixes_once_with_provider_fallthrough() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("auth")).unwrap();
    std::fs::write(root.path().join("auth/account.json"), json!({"type":"portal","prefix":"tenant","excluded_models":["blocked"],"model_aliases":[{"name":"upstream","alias":"public"}]}).to_string()).unwrap();
    let auth_ids = json!({"identifier":"portal","credential_providers":["cred"]});
    let parsed =
        json!({"Handled":true,"Auth":{"Provider":"cred","Metadata":{"access_token":"fixture"}}});
    for (id, response) in [
        (
            "mismatch",
            json!({"Provider":"wrong","Models":[{"id":"wrong"}]}),
        ),
        (
            "winner",
            json!({"Provider":"cred","Models":[{"id":"blocked"},{"id":"upstream"},{"id":"raw"}]}),
        ),
        ("loser", json!({"Models":[{"id":"loser"}]})),
    ] {
        install(
            root.path(),
            id,
            executor(None, true, true),
            "claude",
            json!({"provider":"catalog","models":[{"id":"catalog-only"}]}),
            json!({"ok":true,"result":response}),
            auth_ids.clone(),
            parsed.clone(),
        );
    }
    let app = open(root.path(), json!({"mismatch":{"enabled":true,"priority":30},"winner":{"enabled":true,"priority":20},"loser":{"enabled":true,"priority":10}}), json!({"force-model-prefix":true})).await;
    assert_eq!(models(&app).await, ["tenant/public", "tenant/raw"]);
    assert_eq!(app.scheduler.credentials().len(), 1);
    // Executor ownership is independent of which model provider accepts the auth.
    let (owner, wire) = execute(&app, "tenant/public", None).await;
    assert_eq!(owner, "mismatch");
    assert_eq!(wire["Model"], "upstream");
    assert_eq!(wire["AuthProvider"], "cred");
    assert!(!wire["AuthID"].as_str().unwrap().is_empty());
    let (owner, wire) = execute(&app, "tenant/raw", None).await;
    assert_eq!(owner, "mismatch");
    assert_eq!(wire["Model"], "raw");
    app.shutdown().await.unwrap();
    drop(app);
    let app = open(root.path(), json!({"mismatch":{"enabled":true,"priority":30},"winner":{"enabled":true,"priority":20},"loser":{"enabled":true,"priority":10}}), json!({
        "oauth-excluded-models":{"cred":["upstream"]},
        "oauth-model-alias":{
            "cred":[{"name":"upstream","alias":"global"}],
            "portal":[{"name":"upstream","alias":"wrong-channel"}]
        }
    })).await;
    // Credential exclusions take precedence over global exclusions; prefixes are optional.
    assert_eq!(
        models(&app).await,
        [
            "global",
            "public",
            "raw",
            "tenant/global",
            "tenant/public",
            "tenant/raw"
        ]
    );
    let (owner, wire) = execute(&app, "global", None).await;
    assert_eq!(owner, "mismatch");
    assert_eq!(wire["Model"], "upstream");
    let (owner, wire) = execute(&app, "tenant/public", None).await;
    assert_eq!(owner, "mismatch");
    assert_eq!(wire["Model"], "upstream");
    let (owner, wire) = execute(&app, "tenant/global", None).await;
    assert_eq!(owner, "mismatch");
    assert_eq!(wire["Model"], "upstream");
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn oauth_scope_defaults_keep_catalog_only_and_empty_availability_empty() {
    for scope in [None, Some("oauth"), Some("both")] {
        let root = tempfile::tempdir().unwrap();
        install(
            root.path(),
            "oauth",
            executor(scope, true, true),
            "oauth",
            json!({"provider":"oauth","models":[{"id":"catalog-only"}]}),
            json!({"ok":true,"result":{"Models":[]}}),
            json!({"identifier":"oauth"}),
            json!({"Handled":true,"Auth":{"Provider":"oauth","Metadata":{"access_token":"fixture"}}}),
        );
        let app = open(root.path(), json!({"oauth":{"enabled":true}}), json!({})).await;
        assert!(models(&app).await.is_empty());
        assert!(app.scheduler.credentials().is_empty());
        app.shutdown().await.unwrap();
        std::fs::write(root.path().join("auth/account.json"), r#"{"type":"oauth"}"#).unwrap();
        let app = open(root.path(), json!({"oauth":{"enabled":true}}), json!({})).await;
        assert!(models(&app).await.is_empty());
        assert_eq!(app.scheduler.credentials().len(), 1);
        app.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn native_models_win_cross_provider_conflicts_and_keep_explicit_plugin_binding() {
    let router = Router::new().route("/chat/completions", post(|| async { axum::Json(json!({"id":"native","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"native"},"finish_reason":"stop"}]})) }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let root = tempfile::tempdir().unwrap();
    install(
        root.path(),
        "native-shadow",
        executor(Some("static"), false, false),
        "fallback",
        json!({"provider":"openai-compatible-loopback","models":[{"id":"shared"}]}),
        json!({"ok":true,"result":{}}),
        json!({}),
        json!({"Handled":false}),
    );
    install(
        root.path(),
        "foreign",
        executor(Some("static"), false, false),
        "foreign",
        json!({"provider":"foreign","models":[{"id":"shared"},{"id":"foreign-only"}]}),
        json!({"ok":true,"result":{}}),
        json!({}),
        json!({"Handled":false}),
    );
    let app = open(root.path(), json!({"native-shadow":{"enabled":true,"priority":20},"foreign":{"enabled":true}}), json!({"openai-compatibility":[{"name":"Loopback","base-url":base,"api-key-entries":[{"api-key":"fixture"}],"models":[{"name":"shared"}]}]})).await;
    assert_eq!(models(&app).await, ["foreign-only", "shared"]);
    assert_eq!(execute(&app, "shared", None).await.0, "native");
    assert_eq!(
        execute(&app, "shared", Some("native-shadow")).await.0,
        "native-shadow"
    );
    assert_eq!(execute(&app, "foreign-only", None).await.0, "foreign");
    app.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn disabled_native_credential_leaves_foreign_plugin_model_available() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("auth")).unwrap();
    std::fs::write(
        root.path().join("auth/disabled.json"),
        r#"{"type":"claude","access_token":"synthetic","disabled":true}"#,
    )
    .unwrap();
    install(
        root.path(),
        "foreign",
        executor(Some("static"), false, false),
        "foreign",
        json!({"provider":"foreign","models":[{"id":"claude-sonnet-4-5-20250929"}]}),
        json!({"ok":true,"result":{}}),
        json!({}),
        json!({"Handled":false}),
    );
    let app = open(root.path(), json!({"foreign":{"enabled":true}}), json!({})).await;
    assert_eq!(models(&app).await, ["claude-sonnet-4-5-20250929"]);
    assert_eq!(
        execute(&app, "claude-sonnet-4-5-20250929", None).await.0,
        "foreign"
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_native_per_auth_models_leave_foreign_plugin_model_executable() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("auth")).unwrap();
    std::fs::write(
        root.path().join("auth/account.json"),
        r#"{"type":"claude","access_token":"synthetic"}"#,
    )
    .unwrap();
    install(
        root.path(),
        "native-models",
        executor(Some("oauth"), true, true),
        "claude",
        json!({"provider":"claude","models":[{"id":"claude-sonnet-4-5-20250929"}]}),
        json!({"ok":true,"result":{"Provider":"claude","Models":[]}}),
        json!({"identifier":"claude"}),
        json!({"Handled":false}),
    );
    install(
        root.path(),
        "foreign",
        executor(Some("static"), false, false),
        "foreign",
        json!({"provider":"foreign","models":[{"id":"claude-sonnet-4-5-20250929"}]}),
        json!({"ok":true,"result":{}}),
        json!({}),
        json!({"Handled":false}),
    );
    let app = open(
        root.path(),
        json!({"native-models":{"enabled":true},"foreign":{"enabled":true}}),
        json!({}),
    )
    .await;
    let native = app
        .scheduler
        .credentials()
        .into_iter()
        .find(|credential| credential.provider.as_ref() == "claude")
        .unwrap();
    assert!(!native.disabled);
    assert!(native.models.is_empty());
    assert_eq!(models(&app).await, ["claude-sonnet-4-5-20250929"]);
    assert_eq!(
        execute(&app, "claude-sonnet-4-5-20250929", None).await.0,
        "foreign"
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn host_auth_save_updates_parser_records_synchronously_and_cleans_stale_ids() {
    let root = tempfile::tempdir().unwrap();
    let parsed_plural = json!({"Handled":true,"Auths":[
        {"Provider":"claude","ID":"child-a","Metadata":{"parsed":true}},
        {"Provider":"claude","ID":"child-b","Metadata":{"parsed":true}}
    ]});
    let parsed_empty = json!({"Handled":true,"Auth":{}});
    let mut caps = executor(Some("oauth"), true, true);
    caps["fixture_auth_parse_second"] = json!({"Handled":true,"Auth":{"Provider":"claude","ID":"canonical-child","Metadata":{"parsed":"single"}}});
    caps["fixture_auth_parse_third"] = parsed_empty;
    install(
        root.path(),
        "host-auth-save",
        caps,
        "claude",
        json!({"provider":"claude","models":[]}),
        json!({"ok":true,"result":{}}),
        json!({"identifier":"claude"}),
        parsed_plural,
    );
    let app = open(
        root.path(),
        json!({"host-auth-save":{"enabled":true}}),
        json!({}),
    )
    .await;
    let credentials = app.credentials.as_ref().unwrap();
    credentials
        .save_host_auth("plugin-auth.json", &json!({"type":"claude","revision":1}))
        .await
        .unwrap();
    assert!(app.scheduler.credential("child-a").is_some());
    assert!(app.scheduler.credential("child-b").is_some());
    assert!(
        credentials
            .snapshot()
            .iter()
            .any(|credential| credential.id.as_ref() == "plugin-auth.json")
    );
    let epoch = app.registry.register(
        Arc::from("child-a"),
        Arc::from("claude"),
        Arc::from([Arc::new(oxyproxy_api::registry::ModelInfo {
            id: Arc::from("stale-model"),
            ..Default::default()
        })]),
    );
    assert!(app.registry.replace_fenced(
        "child-a",
        epoch,
        Arc::from([Arc::new(oxyproxy_api::registry::ModelInfo {
            id: Arc::from("stale-model"),
            ..Default::default()
        })]),
    ));
    credentials
        .save_host_auth("plugin-auth.json", &json!({"type":"claude","revision":2}))
        .await
        .unwrap();
    assert!(app.scheduler.credential("canonical-child").is_some());
    assert!(app.scheduler.credential("child-a").is_none());
    assert!(app.scheduler.credential("child-b").is_none());
    assert!(
        !app.registry
            .available(&ScopeSnapshot::default(), Instant::now())
            .iter()
            .any(|model| model.id.as_ref() == "stale-model")
    );
    credentials
        .save_host_auth("plugin-auth.json", &json!({"type":"claude","revision":3}))
        .await
        .unwrap();
    assert!(app.scheduler.credential("canonical-child").is_none());
    assert!(
        credentials
            .snapshot()
            .iter()
            .any(|credential| credential.id.as_ref() == "plugin-auth.json")
    );
    app.reload().await.unwrap();
    assert!(
        credentials
            .snapshot()
            .iter()
            .any(|credential| credential.id.as_ref() == "plugin-auth.json")
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn new_untyped_auth_file_is_reconciled_through_plugin_parser() {
    let root = tempfile::tempdir().unwrap();
    let auth = root.path().join("auth");
    std::fs::create_dir_all(&auth).unwrap();
    install(
        root.path(),
        "untyped-auth",
        executor(Some("oauth"), true, true),
        "claude",
        json!({"provider":"claude","models":[{"id":"plugin-model"}]}),
        json!({"ok":true,"result":{"Provider":"claude","Models":[{"id":"plugin-model"}]}}),
        json!({"identifier":"claude"}),
        json!({
            "Handled":true,
            "Auth":{"Provider":"claude","ID":"plugin-auth","Metadata":{"parsed":true}}
        }),
    );
    let app = open(
        root.path(),
        json!({"untyped-auth":{"enabled":true}}),
        json!({}),
    )
    .await;
    assert!(app.scheduler.credentials().is_empty());

    std::fs::write(auth.join("plugin-auth.json"), r#"{"custom":"untyped"}"#).unwrap();
    app.reload().await.unwrap();

    let credential = app.scheduler.credential("plugin-auth").unwrap();
    assert_eq!(credential.provider.as_ref(), "claude");
    assert_eq!(credential.metadata["parsed"], true);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn catalog_refresh_preserves_runtime_identity_after_plugin_auth_update() {
    let root = tempfile::tempdir().unwrap();
    let auth = root.path().join("auth");
    std::fs::create_dir_all(&auth).unwrap();
    for filename in ["first.json", "second.json"] {
        std::fs::write(
            auth.join(filename),
            r#"{"type":"claude","access_token":"fixture-token","custom":"preserved","untouched":"preserved"}"#,
        )
        .unwrap();
    }
    let catalog = root.path().join("models.json");
    std::fs::write(&catalog, r#"{"claude":[{"id":"before-refresh"}]}"#).unwrap();
    let response = json!({
        "ok":true,
        "result":{
            "Provider":"claude",
            "Models":[{"id":"plugin-model"},{"id":"excluded-model"}],
            "AuthUpdate":{
                "Label":"updated by plugin",
                "Prefix":"team",
                "StorageJSON":STANDARD.encode(serde_json::to_vec(&json!({"access_token":"raw-must-not-win","custom":"raw-must-not-win","storage_only":"saved"})).unwrap()),
                "Metadata":{"plugin_update":"accepted","custom":"updated","nullable":null},
                "Attributes":{"excluded_models":"excluded-model"},
                "NextRefreshAfter":"2099-01-01T00:00:00Z"
            }
        }
    });
    install(
        root.path(),
        "auth-models",
        executor(Some("oauth"), true, true),
        "claude",
        json!({"provider":"claude","models":[]}),
        response,
        json!({"identifier":"claude"}),
        json!({"Handled":false}),
    );
    let app = open(
        root.path(),
        json!({"auth-models":{"enabled":true}}),
        json!({"models":{"catalog":catalog}}),
    )
    .await;
    let before: BTreeMap<_, _> = app
        .scheduler
        .credentials()
        .into_iter()
        .map(|credential| (credential.id.clone(), credential.registration_epoch))
        .collect();
    assert_eq!(before.len(), 2);
    for id in before.keys() {
        let credential = app.scheduler.credential(id).unwrap();
        assert_eq!(credential.metadata["custom"], "updated");
        assert!(!credential.metadata.contains_key("storage_only"));
    }
    std::fs::write(&catalog, r#"{"claude":[{"id":"after-refresh"}]}"#).unwrap();
    tokio::time::timeout(Duration::from_secs(3), refresh_catalog(&app))
        .await
        .unwrap();
    for (id, epoch) in before {
        let credential = app.scheduler.credential(&id).unwrap();
        assert_eq!(credential.registration_epoch, epoch);
        assert_eq!(credential.label.as_ref(), "updated by plugin");
        assert_eq!(credential.prefix.as_ref(), "team");
        assert_eq!(
            credential.attributes["next_refresh_after"],
            "2099-01-01T00:00:00+00:00"
        );
        assert_eq!(
            credential
                .models
                .iter()
                .map(AsRef::as_ref)
                .collect::<Vec<_>>(),
            ["plugin-model", "team/plugin-model"]
        );
        let saved: Value =
            serde_json::from_slice(&std::fs::read(auth.join(id.as_ref())).unwrap()).unwrap();
        assert_eq!(saved["plugin_update"], "accepted");
        assert_eq!(saved["custom"], "updated");
        assert_eq!(saved["untouched"], "preserved");
        assert_eq!(saved["access_token"], "fixture-token");
        assert_eq!(saved["storage_only"], "saved");
        assert_eq!(saved.get("nullable"), Some(&Value::Null));
        assert_eq!(credential.metadata["custom"], "updated");
        assert_eq!(credential.metadata.get("nullable"), Some(&Value::Null));
        assert_eq!(credential.file_name, id);
        assert_eq!(credential.attributes["source_backend"], "file");
        assert_eq!(
            credential.attributes["path"],
            auth.join(id.as_ref()).to_string_lossy()
        );
    }
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn model_auth_updates_publish_fresh_timestamps_and_noops_preserve_them() {
    for (update, marker) in [
        (None, None),
        (Some(json!({})), None),
        (Some(json!({"Label":"updated"})), None),
        (Some(json!({"Label":"updated"})), Some("runtime_only")),
        (Some(json!({"Label":"updated"})), Some("plugin_virtual")),
    ] {
        let root = tempfile::tempdir().unwrap();
        let auth = root.path().join("auth");
        std::fs::create_dir(&auth).unwrap();
        let path = auth.join("account.json");
        let original = json!({"type":"claude","access_token":"fixture"}).to_string();
        std::fs::write(&path, &original).unwrap();
        let catalog = root.path().join("models.json");
        std::fs::write(&catalog, r#"{"claude":[{"id":"before-refresh"}]}"#).unwrap();
        let substantive = update
            .as_ref()
            .is_some_and(|update| update.get("Label").is_some());
        let mut response =
            json!({"ok":true,"result":{"Provider":"claude","Models":[{"id":"plugin-model"}]}});
        if let Some(mut update) = update {
            if let Some(marker) = marker {
                update["Attributes"] = json!({(marker):"true"});
            }
            response["result"]["AuthUpdate"] = update;
        }
        install(
            root.path(),
            "auth-models",
            executor(Some("oauth"), true, true),
            "claude",
            json!({"provider":"claude","models":[]}),
            response,
            json!({"identifier":"claude"}),
            json!({"Handled":false}),
        );
        let app = open(
            root.path(),
            json!({"auth-models":{"enabled":true}}),
            json!({"models":{"catalog":catalog}}),
        )
        .await;
        refresh_catalog(&app).await;
        let old = "2000-01-01T00:00:00Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap();
        for reload in [false, true] {
            let current = app.scheduler.credential("account.json").unwrap();
            let mut seeded = (*current).clone();
            seeded.created_at = Some(old);
            seeded.updated_at = Some(old);
            app.scheduler.register(Arc::new(seeded)).unwrap();
            assert_eq!(
                credential_timestamps(&app, "account.json").await,
                (old, old)
            );
            let started = chrono::Utc::now();
            if reload {
                let config_path = root.path().join("config.yaml");
                let mut config: Value =
                    serde_json::from_slice(&std::fs::read(&config_path).unwrap()).unwrap();
                config["request-retry"] = json!(1);
                std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
                app.reload().await.unwrap();
            } else {
                std::fs::write(&catalog, r#"{"claude":[{"id":"after-refresh"}]}"#).unwrap();
                refresh_catalog(&app).await;
            }
            let finished = chrono::Utc::now();
            let (created, updated) = credential_timestamps(&app, "account.json").await;
            if substantive {
                assert!((started..=finished).contains(&created));
                assert_eq!(created, updated);
                assert!(created > old);
            } else {
                assert_eq!((created, updated), (old, old));
            }
            let credential = app.scheduler.credential("account.json").unwrap();
            assert_eq!(credential.registration_epoch, current.registration_epoch);
            assert_eq!(credential.auth_index, current.auth_index);
            if let Some(marker) = marker {
                assert_eq!(credential.attributes[marker], "true");
                assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
            }
        }
        app.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn model_auth_updates_default_empty_fields_and_retain_file_identity() {
    for (update, disabled, provider, file_name, label) in [
        (json!({}), true, "claude", "account.json", "claude"),
        (
            json!({"Disabled":false}),
            true,
            "claude",
            "account.json",
            "claude",
        ),
        (
            json!({"Provider":null,"ID":null,"FileName":null,"Label":null,"Prefix":" ","ProxyURL":null,"Disabled":null,"Metadata":{},"Attributes":{},"StorageJSON":null,"NextRefreshAfter":"0001-01-01T00:00:00Z"}),
            true,
            "claude",
            "account.json",
            "claude",
        ),
        (
            json!({"Disabled":true,"Attributes":{"path":null,"source":"","source_backend":""}}),
            true,
            "claude",
            "account.json",
            "claude",
        ),
        (
            json!({"NextRefreshAfter":"0001-01-01T00:00:00.000000001Z"}),
            false,
            "claude",
            "account.json",
            "claude",
        ),
        (
            json!({"StorageJSON":STANDARD.encode(" ")}),
            false,
            "claude",
            "account.json",
            "claude",
        ),
        (
            json!({"Label":" enabled ","StorageJSON":STANDARD.encode("null")}),
            false,
            "claude",
            "account.json",
            "enabled",
        ),
        (
            json!({"ID":"different-id","Provider":" OTHER ","FileName":" renamed.json ","Disabled":true}),
            true,
            "other",
            "renamed.json",
            "claude",
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let auth = root.path().join("auth");
        std::fs::create_dir(&auth).unwrap();
        let path = auth.join("account.json");
        std::fs::write(&path, json!({"type":"claude","access_token":"fixture","disabled":true,"prefix":"tenant","proxy_url":"direct"}).to_string()).unwrap();
        install(
            root.path(),
            "auth-models",
            executor(Some("oauth"), true, true),
            "claude",
            json!({"provider":"claude","models":[]}),
            json!({"ok":true,"result":{"Provider":"claude","Models":[{"id":"plugin-model"}],"AuthUpdate":update}}),
            json!({"identifier":"claude"}),
            json!({"Handled":false}),
        );
        let app = open(
            root.path(),
            json!({"auth-models":{"enabled":true}}),
            json!({}),
        )
        .await;
        let credential = app.scheduler.credential("account.json").unwrap();
        assert_eq!(credential.id.as_ref(), "account.json");
        assert_eq!(credential.provider.as_ref(), provider);
        assert_eq!(credential.file_name.as_ref(), file_name);
        assert_eq!(credential.disabled, disabled);
        assert_eq!(credential.label.as_ref(), label);
        assert_eq!(
            credential.status.as_ref(),
            if disabled { "disabled" } else { "active" }
        );
        assert_eq!(credential.prefix.as_ref(), "tenant");
        assert_eq!(credential.proxy_url.as_ref(), "direct");
        assert_eq!(credential.attributes["path"], path.to_string_lossy());
        assert_eq!(credential.attributes["source"], path.to_string_lossy());
        assert_eq!(credential.attributes["source_backend"], "file");
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["type"], provider);
        assert_eq!(saved["disabled"], disabled);
        assert_eq!(saved["access_token"], "fixture");
        assert!(!auth.join("renamed.json").exists());
        assert!(app.scheduler.credential("different-id").is_none());
        app.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn model_auth_updates_apply_runtime_persistence_markers() {
    for marker in ["runtime_only", "plugin_virtual"] {
        let root = tempfile::tempdir().unwrap();
        let auth = root.path().join("auth");
        std::fs::create_dir(&auth).unwrap();
        let path = auth.join("account.json");
        let original = json!({"type":"claude","access_token":"disk-token"}).to_string();
        std::fs::write(&path, &original).unwrap();
        install(
            root.path(),
            "auth-models",
            executor(Some("oauth"), true, true),
            "claude",
            json!({"provider":"claude","models":[]}),
            json!({"ok":true,"result":{"Provider":"claude","Models":[{"id":"plugin-model"}],"AuthUpdate":{
                "Label":"runtime-label",
                "Prefix":"runtime",
                "StorageJSON":STANDARD.encode(" "),
                "Metadata":{"custom":"runtime-value"},
                "Attributes":{(marker):" TrUe "}
            }}}),
            json!({"identifier":"claude"}),
            json!({"Handled":false}),
        );
        let app = open(
            root.path(),
            json!({"auth-models":{"enabled":true}}),
            json!({"force-model-prefix":true}),
        )
        .await;
        let credential = app.scheduler.credential("account.json").unwrap();
        assert_eq!(credential.attributes[marker], " TrUe ");
        assert_eq!(credential.attributes["path"], path.to_string_lossy());
        assert_eq!(credential.label.as_ref(), "runtime-label");
        assert_eq!(credential.metadata["custom"], "runtime-value");
        assert_eq!(credential.metadata["access_token"], "disk-token");
        assert_eq!(models(&app).await, ["runtime/plugin-model"]);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        app.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn virtual_model_auth_updates_merge_metadata_before_storage_portal_hints() {
    let root = tempfile::tempdir().unwrap();
    let auth = root.path().join("auth");
    std::fs::create_dir(&auth).unwrap();
    let path = auth.join("account.json");
    let original = json!({"type":"claude","access_token":"disk-token"}).to_string();
    std::fs::write(&path, &original).unwrap();
    install(
        root.path(),
        "auth-models",
        executor(Some("oauth"), true, true),
        "claude",
        json!({"provider":"claude","models":[]}),
        json!({"ok":true,"result":{"Provider":"claude","Models":[{"id":"plugin-model"}],"AuthUpdate":{
            "ID":"different-id",
            "StorageJSON":STANDARD.encode(serde_json::to_vec(&json!({"oauth_provider":"raw-portal","storage_only":"raw-only","custom":"raw-value"})).unwrap()),
            "Metadata":{"portal":" Metadata-Portal ","custom":null},
            "Attributes":{"custom":null,"excluded_models":""},
            "Disabled":true
        }}}),
        json!({"identifier":"claude"}),
        json!({"Handled":true,"Auths":[
            {"ID":"first","Provider":"claude","Metadata":{"access_token":"first-token","custom":"old-value"},"Attributes":{"custom":"old-value"}},
            {"ID":"second","Provider":"claude","Metadata":{"access_token":"second-token","custom":"old-value"},"Attributes":{"custom":"old-value"}}
        ]}),
    );
    let app = open(
        root.path(),
        json!({"auth-models":{"enabled":true}}),
        json!({}),
    )
    .await;
    for id in ["first", "second"] {
        let credential = app.scheduler.credential(id).unwrap();
        assert_eq!(credential.id.as_ref(), id);
        assert_eq!(credential.file_name.as_ref(), "account.json");
        assert_eq!(credential.attributes["plugin_virtual"], "true");
        assert_eq!(credential.attributes["path"], path.to_string_lossy());
        assert_eq!(credential.attributes["custom"], "");
        assert_eq!(credential.attributes["oauth_provider"], "metadata-portal");
        assert_eq!(credential.metadata["oauth_provider"], "metadata-portal");
        assert_eq!(credential.metadata.get("custom"), Some(&Value::Null));
        assert!(!credential.metadata.contains_key("storage_only"));
        assert!(!credential.metadata.contains_key("disabled"));
        assert!(credential.disabled);
        assert_eq!(credential.status.as_ref(), "disabled");
    }
    assert!(app.scheduler.credential("different-id").is_none());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn static_additions_are_excluded_and_prefixed_without_oauth_aliasing() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("auth")).unwrap();
    std::fs::write(root.path().join("auth/account.json"), json!({"type":"catalog-provider","access_token":"fixture","models":["baseline"],"prefix":"tenant","excluded_models":["blocked"],"model_aliases":[{"name":"raw","alias":"should-not-alias"}]}).to_string()).unwrap();
    install(
        root.path(),
        "catalog",
        json!({"model_registrar":true}),
        "",
        json!({"provider":"catalog-provider","models":[{"id":"blocked"},{"id":"raw"}]}),
        json!({"ok":false}),
        json!({}),
        json!({"Handled":false}),
    );
    let app = open(
        root.path(),
        json!({"catalog":{"enabled":true}}),
        json!({"force-model-prefix":true}),
    )
    .await;
    assert_eq!(models(&app).await, ["tenant/raw"]);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn first_success_ignores_lower_provider_failure_and_equal_priority_uses_plugin_id() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("auth")).unwrap();
    std::fs::write(
        root.path().join("auth/account.json"),
        r#"{"type":"provider","access_token":"fixture"}"#,
    )
    .unwrap();
    for (id, response) in [
        (
            "alpha",
            json!({"ok":true,"result":{"Models":[{"id":"allowed"}]}}),
        ),
        (
            "zeta",
            json!({"ok":false,"error":{"code":"catalog_failed","message":"must not be called"}}),
        ),
    ] {
        install(
            root.path(),
            id,
            executor(Some("oauth"), false, true),
            "provider",
            json!({"provider":"provider","models":[{"id":"catalog-only"}]}),
            response,
            json!({}),
            json!({"Handled":false}),
        );
    }
    let app = open(
        root.path(),
        json!({"alpha":{"enabled":true},"zeta":{"enabled":true}}),
        json!({}),
    )
    .await;
    assert_eq!(models(&app).await, ["allowed"]);
    assert_eq!(execute(&app, "allowed", None).await.0, "alpha");
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn static_executor_uses_first_valid_provider_registration() {
    let root = tempfile::tempdir().unwrap();
    install(
        root.path(),
        "multi",
        executor(Some("static"), false, false),
        "identifier-provider",
        json!({"registrations":[
            {"provider":" ","models":[{"id":"blank-provider"}]},
            {"provider":"empty-provider","models":[]},
            {"provider":" Z-First ","models":[{"id":"first-model"}]},
            {"provider":"a-second","models":[{"id":"second-model"}]},
            {"provider":"z-first","models":[{"id":"merged-model"}]}
        ]}),
        json!({"ok":true,"result":{}}),
        json!({}),
        json!({"Handled":false}),
    );
    let app = open(root.path(), json!({"multi":{"enabled":true}}), json!({})).await;
    assert_eq!(models(&app).await, ["first-model", "merged-model"]);
    let credential = app.scheduler.credentials().into_iter().next().unwrap();
    assert_eq!(credential.provider.as_ref(), "z-first");
    assert_eq!(credential.id.as_ref(), "plugin:multi:z-first:executor");
    assert_eq!(execute(&app, "merged-model", None).await.0, "multi");
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn static_model_claims_precede_executor_provider_binding() {
    let root = tempfile::tempdir().unwrap();
    for (id, provider, catalog) in [
        ("high", "shared-provider", json!({})),
        (
            "low",
            "shared-provider",
            json!({"provider":"shared-provider","models":[{"id":"shared"}]}),
        ),
        (
            "other",
            "other-provider",
            json!({"provider":"other-provider","models":[{"id":"shared"},{"id":"other-only"}]}),
        ),
    ] {
        install(
            root.path(),
            id,
            executor(Some("static"), false, false),
            provider,
            catalog,
            json!({"ok":true,"result":{}}),
            json!({}),
            json!({"Handled":false}),
        );
    }
    let app = open(
        root.path(),
        json!({"high":{"enabled":true,"priority":20},"low":{"enabled":true,"priority":10},"other":{"enabled":true}}),
        json!({}),
    )
    .await;
    assert_eq!(models(&app).await, ["other-only"]);
    assert_eq!(execute(&app, "other-only", None).await.0, "other");
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn executor_without_static_models_still_owns_provider_ahead_of_lower_catalog() {
    let root = tempfile::tempdir().unwrap();
    install(
        root.path(),
        "high",
        executor(Some("static"), false, false),
        "provider",
        json!({}),
        json!({"ok":true,"result":{}}),
        json!({}),
        json!({"Handled":false}),
    );
    install(
        root.path(),
        "low",
        executor(Some("static"), false, false),
        "provider",
        json!({"provider":"provider","models":[{"id":"low-only"}]}),
        json!({"ok":true,"result":{}}),
        json!({}),
        json!({"Handled":false}),
    );
    let app = open(
        root.path(),
        json!({"high":{"enabled":true,"priority":10},"low":{"enabled":true}}),
        json!({}),
    )
    .await;
    assert!(models(&app).await.is_empty());
    assert!(app.scheduler.credentials().is_empty());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn routed_executor_ignores_cross_provider_winners_and_executes_without_auth() {
    let root = tempfile::tempdir().unwrap();
    for (id, provider) in [("high", "a"), ("low", "b")] {
        let mut caps = executor(Some("static"), false, true);
        if id == "low" {
            caps["executor_input_formats"] = json!(["openai", "claude"]);
            caps["executor_output_formats"] = json!(["openai", "claude"]);
            caps["fixture_fail_first"] = json!(true);
        }
        install(
            root.path(),
            id,
            caps,
            provider,
            json!({"provider":provider,"models":[{"id":"shared"}]}),
            json!({"ok":true,"result":{}}),
            json!({}),
            json!({"Handled":false}),
        );
    }
    install(
        root.path(),
        "router",
        json!({"model_router":true,"fixture_route":{"Handled":true,"TargetKind":"executor","Target":"low"}}),
        "",
        json!({}),
        json!({"ok":true,"result":{}}),
        json!({}),
        json!({"Handled":false}),
    );
    let app = open(root.path(), json!({"high":{"enabled":true,"priority":20},"low":{"enabled":true,"priority":10},"router":{"enabled":true}}), json!({"passthrough-headers":true})).await;
    assert_eq!(models(&app).await, ["shared"]);
    assert_eq!(app.scheduler.credentials().len(), 1);
    assert_eq!(app.scheduler.credentials()[0].provider.as_ref(), "a");
    let state = Arc::new(PublicState {
        coordinator: app.coordinator.clone(),
        logger: app.logger.clone(),
        config: app.config.clone(),
        catalogs: app.catalogs.clone(),
        home: None,
        plugins: app.plugins.clone(),
    });
    let router = inference::routes(state);
    let failed = router
        .clone()
        .oneshot(
            Request::post("/v1/chat/completions")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"model":"shared","messages":[{"role":"user","content":"hello"}]})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        failed.status(),
        StatusCode::BAD_GATEWAY,
        "a direct executor failure must not retry or fall back to the public winner"
    );
    let error = to_bytes(failed.into_body(), 1 << 20).await.unwrap();
    assert!(
        std::str::from_utf8(&error)
            .unwrap()
            .contains("direct failure")
    );
    app.tasks.join().await.unwrap();
    for (model, path, stream) in [
        ("shared", "/v1/chat/completions", false),
        ("not-published", "/v1/chat/completions", false),
        ("shared", "/v1/chat/completions", true),
        ("shared", "/v1/messages/count_tokens", false),
    ] {
        let response = router.clone().oneshot(Request::post(path).header("content-type", "application/json")
            .body(Body::from(json!({"model":model,"messages":[{"role":"user","content":"hello"}],"stream":stream}).to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let wire: Value = serde_json::from_slice(
            &STANDARD
                .decode(response.headers()["x-fixture-request"].as_bytes())
                .unwrap(),
        )
        .unwrap();
        assert_eq!(wire["AuthID"], "");
        assert_eq!(wire["AuthProvider"], "");
        assert_eq!(wire["StorageJSON"], Value::Null);
        assert_eq!(wire["AuthMetadata"], Value::Null);
        assert_eq!(wire["AuthAttributes"], Value::Null);
        assert_eq!(wire["Model"], model);
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        if stream {
            assert!(
                std::str::from_utf8(&body)
                    .unwrap()
                    .contains("\"content\":\"low\"")
            );
        } else {
            let body: Value = serde_json::from_slice(&body).unwrap();
            if path.ends_with("count_tokens") {
                assert_eq!(body["input_tokens"], 7);
            } else {
                assert_eq!(body["choices"][0]["message"]["content"], "low");
            }
        }
        app.tasks.join().await.unwrap();
    }
    assert_eq!(models(&app).await, ["shared"]);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn router_skips_oauth_only_or_incompatible_executors_before_static_fallback() {
    let root = tempfile::tempdir().unwrap();
    for (id, caps, route) in [
        (
            "oauth",
            executor(Some("oauth"), true, true),
            json!({"Handled":true,"TargetKind":"self"}),
        ),
        (
            "auth-both",
            executor(Some("both"), true, true),
            json!({"Handled":true,"TargetKind":"self"}),
        ),
        (
            "incompatible",
            json!({"executor":true,"executor_model_scope":"static","executor_input_formats":["unknown"],"executor_output_formats":["unknown"],"model_registrar":true}),
            json!({"Handled":true,"TargetKind":"self"}),
        ),
        (
            "fallback",
            executor(Some("static"), false, true),
            json!({"Handled":true,"TargetKind":"self"}),
        ),
    ] {
        let mut caps = caps;
        caps["model_router"] = json!(true);
        caps["fixture_route"] = route;
        install(
            root.path(),
            id,
            caps,
            id,
            json!({}),
            json!({"ok":true,"result":{}}),
            json!({}),
            json!({"Handled":false}),
        );
    }
    let app = open(root.path(), json!({"oauth":{"enabled":true,"priority":40},"auth-both":{"enabled":true,"priority":30},"incompatible":{"enabled":true,"priority":20},"fallback":{"enabled":true,"priority":10}}), json!({})).await;
    assert!(models(&app).await.is_empty());
    assert!(app.scheduler.credentials().is_empty());
    let (owner, wire) = execute(&app, "unregistered", None).await;
    assert_eq!(owner, "fallback");
    assert_eq!(wire["AuthProvider"], "");
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_execution_receives_unaliased_model_without_the_selection_prefix() {
    let router = Router::new().route("/chat/completions", post(|axum::Json(body): axum::Json<Value>| async move {
        axum::Json(json!({"id":"native","object":"chat.completion","model":body["model"],"choices":[{"index":0,"message":{"role":"assistant","content":body["model"]},"finish_reason":"stop"}]}))
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let root = tempfile::tempdir().unwrap();
    let app = open(root.path(), json!({}), json!({"force-model-prefix":true,"openai-compatibility":[{"name":"Loopback","prefix":"tenant","base-url":base,"api-key-entries":[{"api-key":"fixture"}],"models":[{"name":"raw"}]}]})).await;
    assert_eq!(models(&app).await, ["tenant/raw"]);
    assert_eq!(execute(&app, "tenant/raw", None).await.0, "raw");
    app.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn native_execution_routes_exact_slash_models_and_force_prefix_same_name_models() {
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = requests.clone();
    let router = Router::new().route(
        "/chat/completions",
        post(move |axum::Json(body): axum::Json<Value>| {
            let captured = captured.clone();
            async move {
                let model = body["model"].as_str().unwrap().to_owned();
                captured.lock().unwrap().push(model.clone());
                axum::Json(json!({"id":"native","object":"chat.completion","model":model,"choices":[{"index":0,"message":{"role":"assistant","content":model},"finish_reason":"stop"}]}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let root = tempfile::tempdir().unwrap();
    let app = open(
        root.path(),
        json!({}),
        json!({
            "openai-compatibility": [
                {"name":"Tenant","prefix":"tenant","base-url":base,"api-key-entries":[{"api-key":"prefix"}],"models":[{"name":"other"}]},
                {"name":"Literal","base-url":base,"api-key-entries":[{"api-key":"literal"}],"models":[{"name":"tenant/raw"}]}
            ]
        }),
    )
    .await;
    assert_eq!(models(&app).await, ["other", "tenant/other", "tenant/raw"]);
    assert_eq!(execute(&app, "tenant/raw", None).await.0, "tenant/raw");
    assert_eq!(requests.lock().unwrap().as_slice(), ["tenant/raw"]);
    app.shutdown().await.unwrap();

    let root = tempfile::tempdir().unwrap();
    let app = open(
        root.path(),
        json!({}),
        json!({
            "force-model-prefix": true,
            "openai-compatibility": [{"name":"Raw","prefix":"raw","base-url":base,"api-key-entries":[{"api-key":"fixture"}],"models":[{"name":"raw"}]}]
        }),
    )
    .await;
    assert_eq!(models(&app).await, ["raw", "raw/raw"]);
    assert_eq!(execute(&app, "raw", None).await.0, "raw");
    assert_eq!(execute(&app, "raw/raw", None).await.0, "raw");
    assert_eq!(
        requests.lock().unwrap().as_slice(),
        ["tenant/raw", "raw", "raw"]
    );
    app.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn catalog_only_definitions_keep_first_priority_metadata_per_model() {
    let root = tempfile::tempdir().unwrap();
    for id in ["high", "low"] {
        install(
            root.path(),
            id,
            json!({"model_registrar":true}),
            "",
            json!({"registrations":[
                {"provider":" ","models":[{"id":"ignored"}]},
                {"provider":"Demo", "models":[{"id":" shared ","display_name":id}, {"id":" "}]},
                {"provider":" demo ", "models":[{"id":"shared","display_name":"duplicate"}, {"id":" additional "}]}
            ]}),
            json!({"ok":true,"result":{"Handled":false}}),
            json!({}),
            json!({"Handled":false}),
        );
    }
    let app = open(
        root.path(),
        json!({"high":{"enabled":true,"priority":20},"low":{"enabled":true,"priority":10}}),
        json!({}),
    )
    .await;
    let redis = Arc::new(oxyproxy_api::runtime::redis_output::RedisOutput::new(
        app.config.clone(),
        oxyproxy_api::http::legacy::ManagementAuth::new(Default::default()),
        Default::default(),
    ));
    let router = oxyproxy_api::runtime::http::router(
        app.clone(),
        redis,
        None,
        Some("management-secret".into()),
    )
    .await
    .unwrap();
    let response = router
        .oneshot(
            Request::get("/v8/management/routing/model-definitions/demo")
                .header("Authorization", "Bearer management-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let definitions: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!(definitions["models"].as_array().unwrap().len(), 2);
    assert_eq!(definitions["models"][0]["id"], "shared");
    assert_eq!(definitions["models"][0]["display_name"], "high");
    assert_eq!(definitions["models"][1]["id"], "additional");
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(unix)]
async fn catalog_refresh_reconciles_replaced_grant_before_publishing_models() {
    use std::os::fd::AsRawFd;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let root = tempfile::tempdir().unwrap();
    let auth = root.path().join("auth");
    std::fs::create_dir_all(&auth).unwrap();
    let path = auth.join("account.json");
    let grant_a = json!({"type":"claude","access_token":"grant-a"});
    let grant_b = json!({"type":"claude","access_token":"grant-b"});
    std::fs::write(&path, grant_a.to_string()).unwrap();
    let catalog = root.path().join("models.json");
    std::fs::write(&catalog, r#"{"claude":[{"id":"before"}]}"#).unwrap();
    let (gate, native_gate) = std::os::unix::net::UnixStream::pair().unwrap();
    gate.set_nonblocking(true).unwrap();
    let mut gate = tokio::net::UnixStream::from_std(gate).unwrap();
    let mut caps = executor(Some("oauth"), true, true);
    caps["fixture_auth_gate"] = json!(native_gate.as_raw_fd());
    caps["fixture_auth_retry"] =
        json!({"ok":true,"result":{"Provider":"claude","Models":[{"id":"grant-b-model"}]}});
    install(
        root.path(),
        "auth-models",
        caps,
        "claude",
        json!({"provider":"claude","models":[]}),
        json!({"ok":true,"result":{"Provider":"claude","Models":[{"id":"grant-a-model"}],"AuthUpdate":{"StorageJSON":STANDARD.encode(serde_json::to_vec(&grant_a).unwrap())}}}),
        json!({"identifier":"claude"}),
        json!({"Handled":false}),
    );
    let app = open(
        root.path(),
        json!({"auth-models":{"enabled":true}}),
        json!({"models":{"catalog":catalog}}),
    )
    .await;
    assert_eq!(models(&app).await, ["grant-a-model"]);
    let old_lease = app
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "claude".into(),
                model: "grant-a-model".into(),
                pinned: Some("account.json".into()),
                ..Default::default()
            },
            Instant::now(),
        )
        .unwrap();
    std::fs::write(&catalog, r#"{"claude":[{"id":"after"}]}"#).unwrap();
    let refreshing = tokio::spawn({
        let app = app.clone();
        async move { refresh_catalog(&app).await }
    });
    assert_eq!(gate.read_u8().await.unwrap(), b'B');
    std::fs::write(&path, grant_b.to_string()).unwrap();
    gate.write_all(b"R").await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), refreshing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(models(&app).await, ["grant-b-model"]);
    let credential = app.scheduler.credential("account.json").unwrap();
    assert!(credential.credential_version > old_lease.version);
    app.scheduler.complete_at(
        old_lease,
        AttemptOutcome {
            status: Some(429),
            credential_scoped: true,
            ..Default::default()
        },
        Instant::now(),
    );
    assert!(
        app.scheduler
            .cooldowns(Instant::now())
            .iter()
            .all(|cooldown| { cooldown.credential_id.as_ref() != "account.json" })
    );
    assert_eq!(credential.metadata["access_token"], "grant-b");
    let persisted: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(persisted["access_token"], "grant-b");
    app.shutdown().await.unwrap();
}
