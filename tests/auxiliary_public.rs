use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    routing::any,
};
use http::{HeaderMap, Method, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, coordinator::Coordinator},
    http::public::{auxiliary, state::PublicState},
    logging::{Logger, LoggingConfig},
    providers::{ProviderExecutor, meta::MetaProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, tunnel::Hub},
    scheduler::Scheduler,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, RwLock},
};
#[tokio::test]
async fn native_muse_models_controls_auth_and_no_inference_billing() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/auxiliary/muse.json")).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let upstream=Router::new().fallback(any(|State(captured):State<Arc<Mutex<Vec<Value>>>>,request:Request|async move{
        let (parts,body)=request.into_parts();let body=axum::body::to_bytes(body,16<<20).await.unwrap();
        captured.lock().unwrap().push(json!({"method":parts.method.as_str(),"path":parts.uri.path(),"query":parts.uri.query().unwrap_or(""),"body":String::from_utf8(body.to_vec()).unwrap(),"authorization":parts.headers.get("authorization").and_then(|v|v.to_str().ok()).unwrap_or(""),"cookie":parts.headers.get("cookie").and_then(|v|v.to_str().ok()).unwrap_or(""),"custom":parts.headers.get("x-tbh-test").and_then(|v|v.to_str().ok()).unwrap_or("")}));
        http::Response::builder().header("content-type","application/json").header("etag","\"fixture\"").header("set-cookie","private").body(Body::from("{\"ok\":true}")).unwrap()
    })).with_state(captured.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_address = listener.local_addr().unwrap();
    let supplier = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let config = Arc::new(Config::parse_yaml(b"api-keys: [downstream]\n").unwrap());
    let catalogs = Arc::new(Catalogs::embedded().unwrap());
    let registry = Arc::new(ModelRegistry::default());
    let scheduler = Arc::new(Scheduler::default());
    let tasks = Arc::new(RuntimeTasks::default());
    let models: Vec<Arc<ModelInfo>> = fixture["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| Arc::new(serde_json::from_value(value.clone()).unwrap()))
        .collect();
    let credential = Arc::new(CredentialSnapshot {
        id: "meta".into(),
        provider: "meta".into(),
        status: "active".into(),
        models: models.iter().map(|model| model.id.clone()).collect(),
        proxy_url: "direct".into(),
        attributes: BTreeMap::from([
            ("api_key".into(), "meta-fixture".into()),
            (
                "base_url".into(),
                format!("http://{upstream_address}/nested/v1"),
            ),
            ("source".into(), "config:meta".into()),
        ]),
        ..Default::default()
    });
    scheduler.register(credential).unwrap();
    registry.register("meta".into(), "meta".into(), models.into());
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let coordinator = Arc::new(Coordinator::new(
        config.clone(),
        scheduler,
        registry,
        tasks.clone(),
    ));
    coordinator.register_executor(
        "meta".into(),
        Arc::new(ProviderExecutor::Meta(MetaProvider::new(
            transport,
            None,
            Arc::new(config.value.clone()),
            catalogs.clone(),
            None,
        ))),
    );
    let state = Arc::new(PublicState {
        coordinator,
        logger: Arc::new(Logger::new(LoggingConfig {
            request_log: false,
            commercial_mode: false,
            error_logs_max_files: 10,
            logs_max_total_size_mb: 0,
            directory: directory.path().join("logs"),
            version: "fixture".into(),
        })),
        config: Arc::new(RwLock::new(config)),
        catalogs,
        home: None,
        plugins: Arc::new(RwLock::new(Arc::from([]))),
    });
    let hub = Hub::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let routes = auxiliary::routes(state.clone(), hub.clone());
    let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    let client = wreq::Client::new();
    let response = client
        .get(format!("http://{address}/muse-code/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = client
        .get(format!("http://{address}/muse-code/models"))
        .bearer_auth("downstream")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let models: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert_eq!(models, fixture["expected_routed_models"]);
    for (index, (method, path, body)) in [
        (Method::GET, "/muse-code/config?z=2&key=downstream&a=1", ""),
        (Method::POST, "/muse-code/search", "{\"q\":\"test\"}"),
        (
            Method::POST,
            "/muse-code/browser_open",
            "{\"url\":\"http://127.0.0.1/controlled\"}",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut headers = HeaderMap::new();
        headers.insert("x-tbh-test", "allowed".parse().unwrap());
        headers.insert("cookie", "secret".parse().unwrap());
        let response = client
            .request(method, format!("http://{address}{path}"))
            .bearer_auth("downstream")
            .headers(headers)
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status().as_u16(),
            fixture["responses"][index]["status"].as_u64().unwrap() as u16
        );
        assert_eq!(response.headers().get("etag").unwrap(), "\"fixture\"");
        assert!(response.headers().get("set-cookie").is_none());
        assert_eq!(
            response.text().await.unwrap(),
            fixture["responses"][index]["body"]
        );
    }
    assert_eq!(
        *captured.lock().unwrap(),
        fixture["requests"].as_array().unwrap().clone()
    );
    let response = client
        .get(format!("http://{address}/muse-code/search"))
        .bearer_auth("downstream")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let home = oxyproxy_api::home::HomeClient::new(
        oxyproxy_api::home::HomeConfig::new("redis://127.0.0.1:1".into()),
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
    );
    let home_state = Arc::new(PublicState {
        coordinator: state.coordinator.clone(),
        logger: state.logger.clone(),
        config: state.config.clone(),
        catalogs: state.catalogs.clone(),
        plugins: state.plugins.clone(),
        home: Some(Arc::new(oxyproxy_api::home::lifecycle::HomeRuntime::new(
            home,
        ))),
    });
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        tower::ServiceExt::oneshot(
            auxiliary::routes(home_state, hub.clone()),
            Request::builder()
                .method(Method::POST)
                .uri("/muse-code/search")
                .body(Body::from_stream(futures_util::stream::pending::<
                    Result<bytes::Bytes, std::io::Error>,
                >()))
                .unwrap(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(response.into_body(), 1024)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"error":"Muse Code endpoints are unavailable while Home mode is enabled"})
    );
    hub.close();
    tasks.shutdown().await.unwrap();
    server.abort();
    supplier.abort();
}

#[tokio::test]
async fn application_reload_revokes_idle_tunnel_and_shutdown_closes_peers() {
    use futures_util::StreamExt;
    use oxyproxy_api::{
        runtime::assembly::{Application, ApplicationOptions},
        transport::{
            ConnectionPool, ProxyConfig, TransportProfile, TransportRequest, WebSocketUpgrade,
        },
    };
    use tokio_util::sync::CancellationToken;
    use wreq::ws::message::Message;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("config.yaml");
    let yaml = format!(
        "port: 0\nauth-dir: {}\napi-keys: [first, second]\n",
        directory.path().join("auth").display()
    );
    std::fs::write(&path, &yaml).unwrap();
    let app = Application::from_environment(
        Config::parse_yaml(yaml.as_bytes()).unwrap(),
        path.clone(),
        ApplicationOptions {
            local_model: true,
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
    let routes = auxiliary::routes(state, app.tunnel.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    let transport = Transport::new(TransportConfig::default()).unwrap();
    let connect = |key: &str| TransportRequest {
        method: Method::GET,
        uri: format!("ws://{address}/v1/tunnel?key={key}&role=client&uuid=client&name=Device")
            .parse()
            .unwrap(),
        headers: HeaderMap::new(),
        ordered_headers: vec![],
        body: bytes::Bytes::new(),
        profile: TransportProfile::Standard,
        proxy: ProxyConfig::Direct,
        tls: None,
        pool: ConnectionPool::Disabled,
        timeout: None,
    };
    let WebSocketUpgrade::Connected {
        socket: mut first, ..
    } = transport
        .websocket(connect("first"), CancellationToken::new())
        .await
        .unwrap()
    else {
        panic!("first rejected")
    };
    let _ = first.next().await.unwrap().unwrap();
    let WebSocketUpgrade::Connected {
        socket: mut second, ..
    } = transport
        .websocket(connect("second"), CancellationToken::new())
        .await
        .unwrap()
    else {
        panic!("second rejected")
    };
    let _ = second.next().await.unwrap().unwrap();
    std::fs::write(&path, yaml.replace("[first, second]", "[second]")).unwrap();
    app.reload().await.unwrap();
    let close = first.next().await.unwrap().unwrap();
    assert!(matches!(close,Message::Close(Some(frame))if u16::from(frame.code.clone())==1008));
    app.shutdown().await.unwrap();
    let close = second.next().await.unwrap().unwrap();
    assert!(matches!(close,Message::Close(Some(frame))if u16::from(frame.code.clone())==1001));
    server.abort();
}
