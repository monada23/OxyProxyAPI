use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    response::Response,
    routing::post,
};
use bytes::Bytes;
use http::{HeaderMap, Method};
use oxyproxy_api::{
    core::{CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot},
    providers::gemini::GeminiProvider,
    registry::catalog::Catalogs,
    runtime::credentials::synthesize_config,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

const MODEL: &str = "gemini-2.5-flash";

fn request() -> ExecutionRequest {
    let payload: Bytes = serde_json::to_vec(&json!({
        "model":MODEL, "messages":[{"role":"user","content":"hello"}]
    }))
    .unwrap()
    .into();
    ExecutionRequest {
        model: MODEL.into(),
        payload: payload.clone(),
        original_payload: payload,
        source_format: "openai".into(),
        response_format: "openai".into(),
        stream: false,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1/chat/completions".into(),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: Some("direct".into()),
    }
}

fn context(requested_model: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "vertex-endpoint-parity".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        caller_scope: "vertex-endpoint-parity".into(),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
        scope: ScopeSnapshot::default(),
        requested_model: requested_model.into(),
        route: "/v1/chat/completions".into(),
        source_format: "openai".into(),
        target_format: "gemini".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
    })
}

fn provider(config: Value) -> GeminiProvider {
    GeminiProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        Arc::new(config),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    )
}

fn service_account(credential: &mut CredentialSnapshot) {
    credential.attributes.remove("api_key");
    credential
        .attributes
        .insert("auth_kind".into(), "oauth".into());
    credential.metadata.insert(
        "service_account".into(),
        json!({"client_email":"vertex@example.invalid"}),
    );
    credential
        .metadata
        .insert("access_token".into(), json!("loopback-token"));
    credential
        .metadata
        .insert("project_id".into(), json!("project"));
}

async fn peer(
    State(calls): State<Arc<Mutex<Vec<Value>>>>,
    request: http::Request<Body>,
) -> Response {
    let path = request.uri().path().to_owned();
    let authorization = request
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let body: Value =
        serde_json::from_slice(&to_bytes(request.into_body(), 1024 * 1024).await.unwrap()).unwrap();
    calls
        .lock()
        .await
        .push(json!({"path":path,"authorization":authorization,"body":body}));
    let response = if path.ends_with("/chat/completions") {
        json!({"id":"chat-1","model":MODEL,"choices":[{"index":0,"message":{"role":"assistant","content":"answer"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}})
    } else {
        json!({"candidates":[{"content":{"role":"model","parts":[{"text":"answer"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1,"totalTokenCount":2}})
    };
    Response::builder()
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&response).unwrap()))
        .unwrap()
}

#[tokio::test]
async fn synthesized_vertex_aliases_keep_native_and_openapi_routes_in_both_orders() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(Mutex::new(Vec::<Value>::new()));
    let router = Router::new()
        .route("/{*path}", post(peer))
        .with_state(calls.clone());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    for service in [false, true] {
        for reverse in [false, true] {
            let mut aliases = vec![
                json!({"name":MODEL,"alias":"native-alias","openapi":false}),
                json!({"name":MODEL,"alias":"openapi-alias","openapi":true}),
            ];
            if reverse {
                aliases.reverse();
            }
            let mut config = json!({"vertex-api-key":[{
                "api-key":"loopback-key", "base-url":base,
                "models":aliases, "openapi-location":"configured-location"
            }]});
            let mut credential = synthesize_config(&config).unwrap().remove(0);
            if service {
                service_account(&mut credential);
                credential.metadata.remove("models");
                config["oauth-model-alias"] = json!({"vertex":aliases});
                config["vertex-api-key"] = json!([]);
            }
            let provider = provider(config);
            let credential = Arc::new(credential);
            for (alias, openapi) in [("native-alias", false), ("openapi-alias", true)] {
                let ctx = context(alias);
                let prepared = provider
                    .prepare(
                        request(),
                        credential.clone(),
                        ctx.clone(),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    prepared.request.url.path().ends_with("/chat/completions"),
                    openapi,
                    "service={service}, reverse={reverse}, alias={alias}"
                );
                let expected_path = prepared.request.url.path().to_owned();
                let response = provider
                    .execute(prepared, credential.clone(), ctx, CancellationToken::new())
                    .await
                    .unwrap();
                let body: Value =
                    serde_json::from_slice(&to_bytes(response.body, 1024 * 1024).await.unwrap())
                        .unwrap();
                assert_eq!(body["choices"][0]["message"]["content"], "answer");
                let captured = calls.lock().await.last().unwrap().clone();
                assert_eq!(captured["path"], expected_path);
                if openapi {
                    assert_eq!(captured["body"]["model"], format!("google/{MODEL}"));
                    assert_eq!(
                        captured["authorization"],
                        if service {
                            "Bearer loopback-token"
                        } else {
                            "Bearer loopback-key"
                        }
                    );
                    if service {
                        assert!(
                            expected_path
                                .contains("/projects/project/locations/configured-location/")
                        );
                    }
                } else {
                    assert!(expected_path.ends_with(&format!(
                        "/publishers/google/models/{MODEL}:generateContent"
                    )));
                    assert!(captured["body"]["contents"].is_array());
                }
            }
        }
    }
    assert_eq!(calls.lock().await.len(), 8);
    server.abort();
}

#[tokio::test]
async fn oauth_global_rules_do_not_change_api_key_policy() {
    for global in ["oauth-model-alias", "oauth-settings"] {
        for api_key_policy in [false, true] {
            let mut config = json!({"vertex-api-key":[{
                "api-key":"loopback-key", "base-url":"http://127.0.0.1:1", "openapi":api_key_policy
            }]});
            config[global] = json!({"vertex":[{"name":MODEL,"openapi":!api_key_policy}]});
            let credential = synthesize_config(&config).unwrap().remove(0);
            let mut service = credential.clone();
            service_account(&mut service);
            let provider = provider(config);
            for (credential, expected) in [(credential, api_key_policy), (service, !api_key_policy)]
            {
                let prepared = provider
                    .prepare(
                        request(),
                        Arc::new(credential),
                        context(MODEL),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    prepared.request.url.path().ends_with("/chat/completions"),
                    expected,
                    "global={global}, api-key-policy={api_key_policy}"
                );
            }
        }
    }
}

#[tokio::test]
async fn synthesized_location_precedence_and_matching_config_rewrite_existing_paths() {
    for service in [false, true] {
        let config = json!({"vertex-api-key":[
            {"api-key":"other-key","base-url":"http://other.invalid","openapi-location":"wrong-location"},
            {"api-key":"loopback-key","base-url":"http://127.0.0.1:1/v1/projects/project/locations/existing/endpoints/openapi","openapi":true,"openapi-location":"config-location"}
        ]});
        let credential = synthesize_config(&config).unwrap().remove(1);
        assert_eq!(credential.attributes["openapi_location"], "config-location");
        for (source, expected) in [
            ("attribute", "config-location"),
            ("hyphen-attribute", "hyphen-location"),
            ("metadata", "metadata-location"),
            ("matching-config", "config-location"),
            ("existing", "existing"),
        ] {
            let mut credential = credential.clone();
            let mut config = config.clone();
            if service {
                service_account(&mut credential);
            }
            credential
                .metadata
                .insert("openapi_location".into(), json!("metadata-location"));
            credential
                .metadata
                .insert("location".into(), json!("ordinary-location"));
            if source != "attribute" {
                credential.attributes.remove("openapi_location");
            }
            if source == "hyphen-attribute" {
                credential
                    .attributes
                    .insert("openapi-location".into(), " hyphen-location ".into());
            }
            if source == "matching-config" || source == "existing" {
                credential.metadata.remove("openapi_location");
                // A stale index must not select an unrelated credential's location.
                credential
                    .attributes
                    .insert("config_index".into(), "0".into());
            }
            if source == "existing" {
                config["vertex-api-key"][1]
                    .as_object_mut()
                    .unwrap()
                    .remove("openapi-location");
            }
            let prepared = provider(config)
                .prepare(
                    request(),
                    Arc::new(credential),
                    context(MODEL),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert_eq!(
                prepared.request.url.path(),
                format!(
                    "/v1/projects/project/locations/{expected}/endpoints/openapi/chat/completions"
                ),
                "service={service}, source={source}"
            );
        }
    }
}

#[tokio::test]
async fn requested_alias_matching_preserves_suffix_case_prefix_and_model_consistency() {
    let config = json!({"vertex-api-key":[{
        "api-key":"key", "base-url":"http://127.0.0.1:1", "prefix":"team",
        "models":[
            {"name":MODEL,"alias":"native","openapi":false},
            {"name":MODEL,"alias":"compatible","openapi":true},
            {"name":"unrelated-model","alias":"unrelated","openapi":true}
        ]
    }]});
    let credential = Arc::new(synthesize_config(&config).unwrap().remove(0));
    let provider = provider(config);
    for (alias, openapi) in [
        ("TEAM/COMPATIBLE(high)", true),
        ("team/native(high)", false),
        ("team/unrelated", false),
    ] {
        let prepared = provider
            .prepare(
                request(),
                credential.clone(),
                context(alias),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            prepared.request.url.path().ends_with("/chat/completions"),
            openapi,
            "{alias}"
        );
    }
}

#[tokio::test]
async fn service_account_explicit_location_rewrites_google_path_and_host_without_inference() {
    for (location, host) in [
        ("europe-west1", "europe-west1-aiplatform.googleapis.com"),
        ("global", "aiplatform.googleapis.com"),
        ("eu", "aiplatform.eu.rep.googleapis.com"),
    ] {
        let config = json!({"vertex-api-key":[{
            "api-key":"key", "openapi":true,"openapi-location":location,
            "base-url":"https://us-central1-aiplatform.googleapis.com/v1/projects/project/locations/old/endpoints/openapi"
        }]});
        let mut credential = synthesize_config(&config).unwrap().remove(0);
        service_account(&mut credential);
        let prepared = provider(config)
            .prepare(
                request(),
                Arc::new(credential),
                context(MODEL),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(prepared.request.url.host_str(), Some(host));
        assert_eq!(
            prepared.request.url.path(),
            format!("/v1/projects/project/locations/{location}/endpoints/openapi/chat/completions")
        );
    }
}
