use axum::{
    Router,
    body::{Body, to_bytes},
    extract::ConnectInfo,
    http::{Request, StatusCode, header},
    response::Response,
};
use oxyproxy_api::{
    config::Config,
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
use std::{net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tower::ServiceExt;

// Pinned Go: internal/api/server_routes.go, oauthCallbackSuccessHTML and setupRoutes.
const SUCCESS_HTML: &str = "<html><head><meta charset=\"utf-8\"><title>Authentication successful</title><script>setTimeout(function(){window.close();},5000);</script></head><body><h1>Authentication successful!</h1><p>You can close this window.</p><p>This window will close automatically in 5 seconds.</p></body></html>";
const DEVIN_PATHS: [&str; 2] = ["/callback", "/devin/callback"];

async fn setup(directory: &Path) -> (Arc<Application>, Router) {
    let auth_dir = directory.join("auth");
    let config_path = directory.join("config.yaml");
    let config = format!("port: 8317\nauth-dir: {}\n", auth_dir.display());
    std::fs::write(&config_path, &config).unwrap();
    let app = Application::open(
        Config::parse_yaml(config.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path,
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.join("logs")),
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
    let router = router(app.clone(), output, None, Some("management-secret".into()))
        .await
        .unwrap();
    (app, router)
}

async fn request(router: &Router, method: &str, path: &str, body: &str) -> Response {
    let mut builder = Request::builder().method(method).uri(path);
    if path.starts_with("/v0/management/") || path.starts_with("/v8/management/") {
        builder = builder
            .header(header::AUTHORIZATION, "Bearer management-secret")
            .header(header::CONTENT_TYPE, "application/json");
    }
    let mut request = builder.body(Body::from(body.to_owned())).unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
    ));
    router.clone().oneshot(request).await.unwrap()
}

async fn json(response: Response) -> Value {
    serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap()
}

async fn start(router: &Router, provider: &str) -> String {
    let response = request(
        router,
        "GET",
        &format!("/v8/management/oauth/auth-url?provider={provider}"),
        "",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    json(response).await["state"].as_str().unwrap().to_owned()
}

async fn assert_html(response: Response, devin: bool) {
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/html; charset=utf-8"
    );
    if devin {
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    } else {
        assert!(response.headers().get(header::CACHE_CONTROL).is_none());
    }
    assert_eq!(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .as_ref(),
        SUCCESS_HTML.as_bytes()
    );
}

async fn assert_devin_error(response: Response, message: &str) {
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    assert_eq!(json(response).await, json!({"error": message}));
}

#[tokio::test]
async fn all_public_callback_routes_reach_the_runtime_oauth_sessions() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path()).await;
    for (path, provider) in [
        ("/anthropic/callback", "claude"),
        ("/codex/callback", "codex"),
        ("/antigravity/callback", "antigravity"),
        ("/callback", "devin"),
        ("/devin/callback", "devin"),
    ] {
        let state = start(&router, provider).await;
        // Rejection completes the local session without token exchange or provider access.
        let response = request(
            &router,
            "GET",
            &format!(
                "{path}?provider=devin&state=%20{state}%09&error=&error_description=access_denied"
            ),
            "",
        )
        .await;
        assert_html(response, provider == "devin").await;
        let response = request(
            &router,
            "GET",
            &format!("/v8/management/oauth/status?state={state}"),
            "",
        )
        .await;
        assert_eq!(
            json(response).await,
            json!({"status":"error","error":"OAuth authorization rejected"})
        );
    }
    for path in [
        "/anthropic/callback",
        "/codex/callback",
        "/antigravity/callback",
    ] {
        for query in [
            "",
            "?state=unknown&code=unused",
            "?state=unknown&error_description=denied",
        ] {
            assert_html(
                request(&router, "GET", &format!("{path}{query}"), "").await,
                false,
            )
            .await;
        }
    }
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn devin_requires_trimmed_code_or_error_before_accepting_a_state() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path()).await;
    for path in DEVIN_PATHS {
        let state = start(&router, "devin").await;
        for query in [
            String::new(),
            "state=unknown".into(),
            "state=invalid%2Fstate&code=+%09&error=+%0A&error_description=%20".into(),
            format!("state={state}&code=%20%09&error=%20&error_description=%0A"),
        ] {
            assert_devin_error(
                request(&router, "GET", &format!("{path}?{query}"), "").await,
                "code or error is required",
            )
            .await;
        }
        let response = request(
            &router,
            "GET",
            &format!("/v8/management/oauth/status?state={state}"),
            "",
        )
        .await;
        assert_eq!(json(response).await, json!({"status":"wait"}));
        let response = request(
            &router,
            "GET",
            &format!("{path}?state=%20{state}%09&code=%20&error=%20&error_description=%20access_denied%20"),
            "",
        ).await;
        assert_html(response, true).await;
        let response = request(
            &router,
            "GET",
            &format!("/v8/management/oauth/status?state={state}"),
            "",
        )
        .await;
        assert_eq!(json(response).await["status"], "error");
    }
    // Public normalization must not change management callback errors or cache headers.
    let response = request(
        &router,
        "GET",
        "/v0/management/oauth-callback?state=unknown&code=unused",
        "",
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert!(response.headers().get(header::CACHE_CONTROL).is_none());
    assert_eq!(
        json(response).await,
        json!({"status":"error","error":"unknown or expired state"})
    );
    app.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn devin_unknown_expired_and_wrong_provider_states_are_generic_uncacheable_errors() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path()).await;
    for path in DEVIN_PATHS {
        for query in [
            "code=unused",
            "state=unknown&code=%20unused%20",
            "state=unknown&error=%20access_denied%20",
            "state=unknown&error=%20&error_description=%20denied%20",
            "state=invalid%2Fstate&code=unused",
        ] {
            assert_devin_error(
                request(&router, "GET", &format!("{path}?{query}"), "").await,
                "invalid or expired OAuth callback",
            )
            .await;
        }
        let wrong_provider = start(&router, "codex").await;
        assert_devin_error(
            request(
                &router,
                "GET",
                &format!("{path}?state={wrong_provider}&provider=codex&error=denied"),
                "",
            )
            .await,
            "invalid or expired OAuth callback",
        )
        .await;
        let response = request(
            &router,
            "GET",
            &format!("/v8/management/oauth/status?state={wrong_provider}"),
            "",
        )
        .await;
        assert_eq!(json(response).await, json!({"status":"wait"}));
        let expired = start(&router, "devin").await;
        tokio::time::advance(Duration::from_secs(301)).await;
        assert_devin_error(
            request(
                &router,
                "GET",
                &format!("{path}?state={expired}&code=unused"),
                "",
            )
            .await,
            "invalid or expired OAuth callback",
        )
        .await;
    }
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn v0_oauth_callback_uses_first_duplicate_values_while_v8_rejects_them() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path()).await;

    let state = start(&router, "codex").await;
    let response = request(
        &router,
        "GET",
        &format!("/v0/management/oauth-callback?state={state}&state=unknown&code=first&code=second&provider=codex&provider=claude&error=denied"),
        "",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &router,
        "GET",
        &format!("/v8/management/oauth/status?state={state}"),
        "",
    )
    .await;
    assert_eq!(
        json(response).await,
        json!({"status":"error","error":"OAuth authorization rejected"})
    );

    let state = start(&router, "codex").await;
    let response = request(
        &router,
        "GET",
        &format!("/v8/management/oauth/callback?state={state}&state=unknown&code=first&code=second&provider=codex&provider=claude"),
        "",
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(
        &router,
        "GET",
        &format!("/v8/management/oauth/status?state={state}"),
        "",
    )
    .await;
    assert_eq!(json(response).await, json!({"status":"wait"}));

    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn codex_public_callback_rejects_a_locally_created_siwc_session() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path()).await;
    let response = request(
        &router,
        "POST",
        "/v8/management/credentials?name=codex.json",
        &json!({"type":"codex","email":"fixture@example.invalid","account_id":"account","access_token":"local-access","refresh_token":"local-refresh"}).to_string(),
    ).await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &router,
        "POST",
        "/v8/management/oauth/siwc/bind",
        r#"{"name":"codex.json"}"#,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let binding = json(response).await;
    assert_eq!(binding["flow"], "siwc_bind");
    let state = binding["state"].as_str().unwrap();
    let response = request(
        &router,
        "GET",
        &format!("/codex/callback?state={state}&code=unused"),
        "",
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert!(response.headers().get(header::CACHE_CONTROL).is_none());
    assert_eq!(
        json(response).await["error"],
        "SIWC callbacks require /v8/management/oauth/callback"
    );
    let response = request(
        &router,
        "GET",
        &format!("/v8/management/oauth/status?state={state}"),
        "",
    )
    .await;
    assert_eq!(json(response).await, json!({"status":"wait"}));
    app.shutdown().await.unwrap();
}
