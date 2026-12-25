use base64::Engine;
use oxyproxy_api::{
    runtime::oauth::{OAuthManager, OAuthSpec},
    transport::{ProxyConfig, Transport, TransportConfig, TransportProfile},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
fn manager() -> Arc<OAuthManager> {
    Arc::new(OAuthManager::new(Arc::new(
        Transport::new(TransportConfig::default()).unwrap(),
    )))
}
#[tokio::test(start_paused = true)]
async fn oauth_pkce_profiles_expiry_and_cancel() {
    let manager = manager();
    for (provider, length) in [
        ("codex", 128),
        ("claude", 128),
        ("antigravity", 128),
        ("devin", 86),
    ] {
        let (spec, redirect) = OAuthSpec::provider(provider, &json!({})).unwrap();
        let (state, authorization) = manager.begin(spec, redirect).unwrap();
        let url = url::Url::parse(&authorization).unwrap();
        let query: BTreeMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(query["state"], state);
        assert_eq!(query["code_challenge"].len(), 43);
        assert_eq!(query["code_challenge_method"], "S256");
        if provider == "devin" {
            assert!(!query.contains_key("client_id"));
        }
        assert!(manager.status(&state).is_ok());
        let _ = length;
        manager.cancel(&state);
        assert!(manager.status(&state).is_err());
    }
    let (state, _) = manager.begin_provider("codex", &json!({}), None).unwrap();
    tokio::time::advance(Duration::from_secs(600)).await;
    assert!(manager.status(&state).is_err());
}
#[tokio::test]
async fn codex_browser_exchange_pkce_and_unknown_fields() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/token", listener.local_addr().unwrap());
    let payload=base64::engine::general_purpose::URL_SAFE.encode(serde_json::to_vec(&json!({"email":"fixture@example.invalid","https://api.openai.com/auth":{"chatgpt_account_id":"account","chatgpt_plan_type":" plus "}})).unwrap());
    let id_token = format!("e30.{payload}.signature");
    let seen = Arc::new(Mutex::new(None));
    let captured = seen.clone();
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let app=axum::Router::new().route("/token",axum::routing::post(move|headers:http::HeaderMap,body:bytes::Bytes|{let seen=captured.clone();let id_token=id_token.clone();async move{assert_eq!(headers[http::header::CONTENT_TYPE],"application/x-www-form-urlencoded");let form:BTreeMap<_,_>=url::form_urlencoded::parse(&body).into_owned().collect();assert_eq!(form["grant_type"],"authorization_code");assert_eq!(form["code"],"fixture-code");assert_eq!(form["code_verifier"].len(),128);*seen.lock().unwrap()=Some(form);axum::Json(json!({"access_token":"access","refresh_token":"refresh","id_token":id_token,"expires_in":3600,"unknown":{"keep":true}}))}}));
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    let manager = manager();
    let (mut spec, redirect) = OAuthSpec::provider("codex", &json!({})).unwrap();
    spec.token_url = endpoint;
    let (state, _) = manager.begin(spec, redirect).unwrap();
    let result = manager
        .callback(&state, "fixture-code", None, ProxyConfig::Direct)
        .await
        .unwrap();
    assert_eq!(result["email"], "fixture@example.invalid");
    assert_eq!(result["account_id"], "account");
    assert_eq!(result["plan_type"], "plus");
    assert_eq!(result["unknown"]["keep"], true);
    assert_eq!(manager.status(&state).unwrap().status, "ok");
    assert!(
        manager
            .callback(&state, "fixture-code", None, ProxyConfig::Direct)
            .await
            .is_err()
    );
    assert!(seen.lock().unwrap().is_some());
    stop.cancel();
    server.await.unwrap();
}
#[tokio::test]
async fn codex_device_exchange_persists_account_and_plan() {
    use oxyproxy_api::runtime::{
        credentials::Credentials, oauth::codex_device::CodexDeviceEndpoints,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let payload = base64::engine::general_purpose::URL_SAFE.encode(serde_json::to_vec(&json!({"email":"device@example.invalid","https://api.openai.com/auth":{"chatgpt_account_id":"device-account","chatgpt_plan_type":" team "}})).unwrap());
    let id_token = format!("e30.{payload}.signature");
    let app = axum::Router::new()
        .route("/usercode", axum::routing::post(|axum::Json(body): axum::Json<Value>| async move {
            assert!(body["client_id"].as_str().is_some_and(|id| !id.is_empty()));
            axum::Json(json!({"device_auth_id":" device-id ","usercode":" DEVICE-CODE ","interval":" 7 "}))
        }))
        .route("/poll", axum::routing::post(|axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(body, json!({"device_auth_id":"device-id","user_code":"DEVICE-CODE"}));
            axum::Json(json!({"authorization_code":" device-code ","code_verifier":" device-verifier ","code_challenge":" challenge "}))
        }))
        .route("/exchange", axum::routing::post(move |body: bytes::Bytes| {
            let id_token = id_token.clone();
            async move {
                let form: BTreeMap<_, _> = url::form_urlencoded::parse(&body).into_owned().collect();
                assert_eq!(form["grant_type"], "authorization_code");
                assert_eq!(form["code"], "device-code");
                assert_eq!(form["code_verifier"], "device-verifier");
                assert_eq!(form["redirect_uri"], "https://auth.openai.com/deviceauth/callback");
                axum::Json(json!({"access_token":"device-access","refresh_token":"device-refresh","id_token":id_token,"expires_in":3600}))
            }
        }));
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    let manager = manager();
    let device = manager
        .start_codex_device(
            Some(&CodexDeviceEndpoints {
                user_code: format!("{base}/usercode"),
                poll: format!("{base}/poll"),
                exchange: format!("{base}/exchange"),
            }),
            ProxyConfig::Direct,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(device.user_code, "DEVICE-CODE");
    assert_eq!(device.interval, 7);
    let state = device.state.clone();
    let token = manager
        .poll_device(device, ProxyConfig::Direct)
        .await
        .unwrap();
    assert_eq!(manager.status(&state).unwrap().status, "ok");
    let root = tempfile::tempdir().unwrap();
    let credentials = Credentials::open(root.path().to_owned()).unwrap();
    let saved = credentials.save_login(token, None).await.unwrap();
    let stored: Value =
        serde_json::from_slice(&std::fs::read(root.path().join(saved.file_name.as_ref())).unwrap())
            .unwrap();
    assert_eq!(stored["email"], "device@example.invalid");
    assert_eq!(stored["account_id"], "device-account");
    assert_eq!(stored["plan_type"], "team");
    assert_eq!(stored["access_token"], "device-access");
    assert_eq!(stored["refresh_token"], "device-refresh");
    assert!(
        saved
            .file_name
            .ends_with("-device@example.invalid-team.json")
    );
    stop.cancel();
    server.await.unwrap();
}
#[tokio::test]
async fn siwc_callback_requires_issued_registration_before_exchange() {
    let manager = manager();
    let spec = OAuthSpec {
        provider: "codex-siwc".into(),
        authorization_url: "https://auth.openai.com/api/accounts/authorize".into(),
        token_url: "http://127.0.0.1:1/unreachable".into(),
        client_id: "dynamic_agent_client".into(),
        client_secret: None,
        scopes: Vec::new(),
        extra_authorize: Vec::new(),
        extra_token: Vec::new(),
        profile: TransportProfile::Standard,
    };
    let (state, _) = manager
        .begin(spec, "http://127.0.0.1:1455/auth/callback".into())
        .unwrap();
    let parameters = BTreeMap::from([
        ("state".into(), state.clone()),
        ("code".into(), "code".into()),
    ]);
    let result = manager
        .callback_parameters(&state, &parameters, ProxyConfig::Direct)
        .await;
    assert!(result.unwrap_err().to_string().contains("issued client ID"));
    assert_eq!(manager.status(&state).unwrap().status, "error");
}
