use axum::{body::Body, Router};
use http::Request;
use oxyproxy_api::{
    config::Config,
    core::{UPSTREAM_REVISION, coordinator::Coordinator},
    http::public::{inference::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::Scheduler,
};
use serde_json::Value;
use std::sync::{Arc, RwLock};
use tower::ServiceExt;

#[tokio::test]
async fn gemini_model_list_route_matches_pinned_go_cases() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/public_gemini_model_list/model_list.json"))
            .unwrap();
    assert_eq!(fixture["source"], UPSTREAM_REVISION);

    let api_keys = serde_json::to_string(&fixture["input"]["api_keys"]).unwrap();
    let config = Arc::new(
        Config::parse_yaml(format!("api-keys: {api_keys}\n").as_bytes()).unwrap(),
    );
    let registry = Arc::new(ModelRegistry::default());
    let coordinator = Arc::new(Coordinator::new(
        config.clone(),
        Arc::new(Scheduler::default()),
        registry.clone(),
        None,
        Arc::new(RuntimeTasks::default()),
    ));
    let directory = tempfile::tempdir().unwrap();
    let logger = Arc::new(Logger::new(LoggingConfig {
        request_log: false,
        commercial_mode: false,
        error_logs_max_files: 0,
        logs_max_total_size_mb: 0,
        directory: directory.path().join("logs"),
        version: "fixture".into(),
    }));
    let state = Arc::new(PublicState {
        coordinator,
        logger,
        config: Arc::new(RwLock::new(config)),
        catalogs: Arc::new(Catalogs::embedded().unwrap()),
        home: None,
        plugins: Arc::new(RwLock::new(Arc::from([]))),
    });
    let app: Router = routes(state);

    for case in fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["status"].as_u64() == Some(200))
    {
        let scenario = fixture["input"]["scenarios"]
            .as_array()
            .unwrap()
            .iter()
            .find(|scenario| scenario["name"] == case["scenario"]);
        if let Some(scenario) = scenario {
            let models: Vec<Arc<ModelInfo>> = scenario["models"]
                .as_array()
                .unwrap()
                .iter()
                .map(|model| Arc::new(serde_json::from_value(model.clone()).unwrap()))
                .collect();
            registry.register(
                "fixture-catalog".into(),
                fixture["input"]["provider"].as_str().unwrap().into(),
                models.into(),
            );
        }

        let mut request = Request::builder()
            .method(case["method"].as_str().unwrap())
            .uri(case["path"].as_str().unwrap());
        for (name, value) in case["headers"].as_object().unwrap() {
            request = request.header(name, value.as_str().unwrap());
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            response.status().as_u16(),
            case["status"].as_u64().unwrap() as u16,
            "{}",
            case["name"]
        );
        assert_eq!(
            response.headers()["content-type"],
            case["content_type"].as_str().unwrap(),
            "{}",
            case["name"]
        );
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_eq!(
            std::str::from_utf8(&body).unwrap(),
            case["body_raw"].as_str().unwrap(),
            "{}",
            case["name"]
        );
    }
}
