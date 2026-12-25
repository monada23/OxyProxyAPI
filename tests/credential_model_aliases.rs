use axum::{Router, body::Body};
use http::{Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::ScopeSnapshot,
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
use std::time::{Duration, Instant};
use tower::ServiceExt;

async fn patch(router: &Router, value: Value) -> StatusCode {
    router
        .clone()
        .oneshot(
            Request::patch("/v8/management/credentials/fields")
                .header("authorization", "Bearer alias-management")
                .header("content-type", "application/json")
                .body(Body::from(value.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

fn models(app: &Application) -> Vec<String> {
    let mut ids: Vec<_> = app
        .registry
        .available(&ScopeSnapshot::default(), Instant::now())
        .into_iter()
        .map(|model| model.id.to_string())
        .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn credential_alias_patch_reloads_catalog_and_null_clears_per_auth_alias() {
    let root = tempfile::tempdir().unwrap();
    let auth_dir = root.path().join("auth");
    std::fs::create_dir(&auth_dir).unwrap();
    let credential_path = auth_dir.join("claude.json");
    std::fs::write(
        &credential_path,
        json!({
            "type":"claude", "auth_kind":"oauth", "access_token":"test",
            "models":["unpublished-string", {"name":"claude-sonnet-4-5-20250929","alias":"metadata-public","fork":true}],
            "model-aliases":[{"name":"claude-sonnet-4-5-20250929","alias":"file-public","fork":true}]
        })
        .to_string(),
    )
    .unwrap();
    let catalog_path = root.path().join("models.json");
    std::fs::write(
        &catalog_path,
        json!({"claude":[{"id":"claude-sonnet-4-5-20250929"}]}).to_string(),
    )
    .unwrap();
    let config_path = root.path().join("config.yaml");
    let config = json!({
        "port":8317, "auth-dir":auth_dir, "models":{"catalog":catalog_path},
        "oauth-model-alias":{"claude":[{"name":"claude-sonnet-4-5-20250929","alias":"global-public","fork":true}]}
    });
    let bytes = serde_json::to_vec(&config).unwrap();
    std::fs::write(&config_path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path,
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
    let output = std::sync::Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let router = router(app.clone(), output, None, Some("alias-management".into()))
        .await
        .unwrap();

    let refresh = router
        .clone()
        .oneshot(
            Request::post("/v8/management/models/refresh")
                .header("authorization", "Bearer alias-management")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(refresh.status(), StatusCode::OK);
    let initial = models(&app);
    assert!(initial.iter().any(|id| id == "file-public"));
    assert!(initial.iter().any(|id| id == "metadata-public"));
    assert!(initial.iter().any(|id| id == "claude-sonnet-4-5-20250929"));

    assert_eq!(patch(&router, json!({"name":"claude.json", "model_aliases":[
        {"name":"claude-sonnet-4-5-20250929", "alias":"patched-public", "fork":true, "display-name":"Patched native"}
    ]})).await, StatusCode::OK);
    let reloaded = models(&app);
    assert!(reloaded.iter().any(|id| id == "patched-public"));
    let catalog = app
        .registry
        .available(&ScopeSnapshot::default(), Instant::now());
    let alias = catalog
        .iter()
        .find(|model| model.id.as_ref() == "patched-public")
        .unwrap();
    assert_eq!(
        alias.metadata["source_model_id"],
        "claude-sonnet-4-5-20250929"
    );
    assert_eq!(
        alias.metadata["oauth_alias_source"],
        "claude-sonnet-4-5-20250929"
    );
    assert_eq!(alias.metadata["display_name"], "Patched native");
    assert!(!reloaded.iter().any(|id| id == "file-public"));
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(&credential_path).unwrap()).unwrap()["model_aliases"]
            [0]["alias"],
        "patched-public"
    );

    assert_eq!(
        patch(&router, json!({"name":"claude.json", "model_aliases":null})).await,
        StatusCode::OK
    );
    let cleared = models(&app);
    assert!(!cleared.iter().any(|id| id == "patched-public"));
    assert!(cleared.iter().any(|id| id == "global-public"));
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn configured_model_options_reach_registry_and_codex_catalog() {
    let root = tempfile::tempdir().unwrap();
    let auth_dir = root.path().join("auth");
    std::fs::create_dir(&auth_dir).unwrap();
    std::fs::write(
        auth_dir.join("vertex.json"),
        json!({
            "type":"vertex", "access_token":"synthetic", "openapi_models":"meta/llama-proof",
            "models":[{"name":"partner/proof","alias":"vertex-public"}]
        })
        .to_string(),
    )
    .unwrap();
    let config_path = root.path().join("config.yaml");
    let config = json!({
        "port":8317,"auth-dir":auth_dir,
        "claude-api-key":[{"api-key":"fixture","models":[{"name":"custom-claude","alias":"claude-alias"}]}],
        "gemini-api-key":[{"api-key":"fixture","models":[{"name":"custom-gemini","alias":"gemini-alias"}]}],
        "vertex-api-key":[{"api-key":"fixture","base-url":"http://127.0.0.1:1","models":[{"name":"publishers/Partner/models/test","alias":"vertex-partner"}]}],
        "codex-api-key":[{"api-key":"test","base-url":"http://127.0.0.1:1","models":[{
            "name":"configured-codex","alias":"public-codex",
            "display-name":"Configured Codex","max-context-length":32768,
            "thinking":{"min":0,"max":4096,"zero-allowed":true,
                "dynamic-allowed":true,"disable-type":" none ","levels":["low","high"]}
        }]}],
        "openai-compatibility":[{"name":"options","base-url":"http://127.0.0.1:1",
            "api-key-entries":[{"api-key":"test"}],"models":[{
                "name":"compat-native","alias":"compat-public",
                "thinking":{"levels":[" Low ","none","low","AUTO"]},
                "input-modalities":[" TEXT ","image"],"output-modalities":["TEXT","audio"]
            }]}]
    });
    let bytes = serde_json::to_vec(&config).unwrap();
    std::fs::write(&config_path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir: auth_dir.clone(),
            config_path,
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

    let models = app
        .registry
        .available(&ScopeSnapshot::default(), Instant::now());
    let vertex = models
        .iter()
        .find(|model| model.id.as_ref() == "vertex-public")
        .unwrap();
    assert_eq!(vertex.owned_by.as_ref(), "partner");
    assert_eq!(vertex.metadata["metadata_model_id"], "partner/proof");
    assert_eq!(
        vertex.thinking.as_ref().unwrap().levels,
        ["low", "medium", "high"]
    );
    assert!(
        models
            .iter()
            .any(|model| model.id.as_ref() == "meta/llama-proof")
    );
    for (id, owner, kind) in [
        ("public-codex", "openai", "openai"),
        ("claude-alias", "anthropic", "claude"),
        ("gemini-alias", "google", "gemini"),
        ("vertex-partner", "partner", "vertex"),
    ] {
        let entry = models.iter().find(|model| model.id.as_ref() == id).unwrap();
        assert_eq!(
            (entry.owned_by.as_ref(), entry.kind.as_ref()),
            (owner, kind)
        );
        assert!(entry.created > 0);
    }
    let codex = models
        .iter()
        .find(|model| model.id.as_ref() == "public-codex")
        .unwrap();
    assert_eq!(codex.metadata["display_name"], "Configured Codex");
    assert_eq!(codex.metadata["max_context_length"], 32768);
    assert_eq!(codex.metadata["context_length"], 32768);
    assert!(!codex.support_configuration_update);
    let thinking = codex.thinking.as_ref().unwrap();
    assert!(thinking.zero_allowed);
    assert!(thinking.dynamic_allowed);
    assert_eq!(thinking.disable_type, " none ");
    let compat = models
        .iter()
        .find(|model| model.id.as_ref() == "compat-public")
        .unwrap();
    let thinking = compat.thinking.as_ref().unwrap();
    assert_eq!(thinking.levels, ["low", "none", "auto"]);
    assert!(thinking.zero_allowed && thinking.dynamic_allowed);
    assert_eq!(
        compat.metadata["supported_input_modalities"],
        json!(["text", "image"])
    );
    assert_eq!(
        compat.metadata["supported_output_modalities"],
        json!(["text", "audio"])
    );

    let output = std::sync::Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let router = router(app.clone(), output, None, None).await.unwrap();
    let response = router
        .oneshot(
            Request::get("/v1/models?client_version=cpa")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let catalog: Value = serde_json::from_slice(&body).unwrap();
    let public = catalog["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|model| model["slug"] == "public-codex")
        .unwrap();
    assert_eq!(public["display_name"], "Configured Codex");
    assert_eq!(public["context_window"], 32768);
    assert_eq!(public["max_context_window"], 32768);
    assert!(
        public["supported_reasoning_levels"]
            .as_array()
            .unwrap()
            .iter()
            .any(|level| level["effort"] == "low")
    );
    app.shutdown().await.unwrap();
}
