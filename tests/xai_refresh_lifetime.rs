use axum::{Router, body::Body, extract::State, response::Response, routing::post};
use oxyproxy_api::{
    core::CredentialSnapshot,
    providers::xai::XaiProvider,
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
struct Exchange {
    dispatched: Arc<Notify>,
    release: Arc<Notify>,
    calls: Arc<AtomicUsize>,
}

#[tokio::test]
async fn dispatched_refresh_retains_rotated_grant_after_caller_cancellation() {
    let exchange = Exchange {
        dispatched: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/token", listener.local_addr().unwrap());
    let router = Router::new().route("/token", post(|State(state): State<Exchange>| async move {
        state.calls.fetch_add(1, Ordering::SeqCst);
        state.dispatched.notify_one();
        state.release.notified().await;
        Response::new(Body::from(json!({"access_token":"renewed-access", "refresh_token":"rotated-grant", "expires_in":3600}).to_string()))
    })).with_state(exchange.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let provider = Arc::new(XaiProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    ));
    let credential = Arc::new(CredentialSnapshot {
        id: "refresh-lifetime".into(),
        provider: "xai".into(),
        proxy_url: "direct".into(),
        metadata: serde_json::from_value(
            json!({"refresh_token":"original-grant", "token_endpoint":endpoint}),
        )
        .unwrap(),
        ..Default::default()
    });
    let cancel = CancellationToken::new();
    let task = {
        let provider = provider.clone();
        let credential = credential.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move { provider.refresh(credential, cancel).await.unwrap() })
    };
    exchange.dispatched.notified().await;
    cancel.cancel();
    exchange.release.notify_one();
    let renewed = task.await.unwrap();
    assert_eq!(renewed.metadata["refresh_token"], "rotated-grant");
    assert_eq!(renewed.metadata["access_token"], "renewed-access");
    let cached = provider
        .refresh(credential, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(cached.metadata["refresh_token"], "rotated-grant");
    assert_eq!(exchange.calls.load(Ordering::SeqCst), 1);
    server.abort();
}

#[tokio::test]
async fn refreshed_cli_version_survives_provider_replacement_in_outbound_headers() {
    use axum::{extract::Request, routing::get};
    use oxyproxy_api::core::PreparedRequest;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new()
        .route(
            "/version",
            get(|| async { axum::Json(json!({"version":"1.2.3"})) }),
        )
        .route(
            "/inspect",
            post(|request: Request| async move {
                request.headers()["user-agent"].to_str().unwrap().to_owned()
            }),
        );
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let catalogs = Arc::new(Catalogs::embedded().unwrap());
    let previous = Arc::new(XaiProvider::new(
        transport.clone(),
        Arc::new(json!({})),
        catalogs.clone(),
        None,
    ));
    previous
        .refresh_client_version(
            &format!("{base}/version"),
            "direct".into(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let replacement = Arc::new(XaiProvider::new(
        transport,
        Arc::new(json!({})),
        catalogs,
        None,
    ));
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    replacement.start_version_updater(Some(&previous), shutdown, "http://127.0.0.1:9".into());
    let response = replacement
        .http_request(
            PreparedRequest {
                method: http::Method::POST,
                url: format!("{base}/inspect").parse().unwrap(),
                headers: Default::default(),
                body: Default::default(),
                proxy_override: Some("direct".into()),
            },
            Arc::new(CredentialSnapshot {
                attributes: [("api_key".into(), "synthetic-key".into())].into(),
                ..Default::default()
            }),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        axum::body::to_bytes(response.body, 1024).await.unwrap(),
        "xai-grok-workspace/1.2.3"
    );
    server.abort();
}
