use axum::{
    Router,
    body::{Body, to_bytes},
    extract::ConnectInfo,
    response::IntoResponse,
};
use http::{HeaderMap, Method, Request, StatusCode};
use oxyproxy_api::{
    config::{Config, ConfigManager, ConfigSnapshot, ConfigWriteError},
    http::legacy::{
        LegacyOperation, LegacyOperations, LegacyState, ManagementAuth, ManagementAuthConfig,
    },
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::{finish_router, router},
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use std::{borrow::Cow, future::Future, net::SocketAddr, pin::Pin, sync::Arc, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const OLD: &str = "90c50b83-875e-405b-8615-eaa744fe823c";
const NEW: &str = "a299da63-f093-40bf-b097-76a4d87157d4";
const LATER: &str = "c63ef609-8769-44b8-bc51-a34cf46c49fd";

async fn wire(address: SocketAddr, path: &str) -> (HeaderMap, Vec<u8>) {
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer fixture-management\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await.unwrap();
    let end = bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap();
    let head = std::str::from_utf8(&bytes[..end]).unwrap();
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
    let mut headers = HeaderMap::new();
    for line in head.split("\r\n").skip(1) {
        let (name, value) = line.split_once(':').unwrap();
        headers.append(
            name.parse::<http::HeaderName>().unwrap(),
            value.trim().parse().unwrap(),
        );
    }
    assert!(!headers.contains_key("transfer-encoding"));
    (headers, bytes[end + 4..].to_vec())
}

fn encode(text: &str, encoding: u8) -> Vec<u8> {
    if encoding == 0 {
        return [b"\xef\xbb\xbf".as_slice(), text.as_bytes()].concat();
    }
    let mut bytes = if encoding == 1 {
        vec![0xff, 0xfe]
    } else {
        vec![0xfe, 0xff]
    };
    for unit in text.encode_utf16() {
        bytes.extend_from_slice(&if encoding == 1 {
            unit.to_le_bytes()
        } else {
            unit.to_be_bytes()
        });
    }
    bytes
}

#[tokio::test]
async fn initial_runtime_identity_projects_authenticated_json_and_yaml_without_disk_writes() {
    for (encoding, explicit) in [(0, false), (1, false), (2, false), (0, true)] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.yaml");
        let auth_dir = directory.path().join("auth");
        let identity = if explicit {
            format!(
                "  server-id: ' {} ' # explicit identity\r\n",
                OLD.to_uppercase()
            )
        } else {
            String::new()
        };
        let native = "# retained native fields Ω\r\nnative: {stamp: 2026-01-02, binary: !!binary c2FmZQ==, auth_index: plugin-owned}\r\n";
        let plugin = "# retained plugin fields Ω\r\nplugins:\r\n  configs:\r\n    fixture:\r\n      enabled: false\r\n      config: {stamp: 2026-01-02, binary: !!binary c2FmZQ==, auth_index: plugin-owned}\r\n";
        let suffix = "---\r\n# untouched second document Ω\r\nserver: {server-id: unrelated}\r\n";
        let text = format!(
            "config-version: 8\r\nserver:\r\n  port: 8317\r\n{identity}auth-dir: {}\r\napi-keys:\r\n  gemini:\r\n    - name: fixture\r\n      keys: [{{api-key: fixture-upstream, auth_index: keep-on-read}}]\r\n{native}{plugin}{suffix}",
            auth_dir.display()
        );
        let raw = encode(&text, encoding);
        std::fs::write(&path, &raw).unwrap();
        let expected_etag = format!("\"{}\"", Config::parse_yaml(&raw).unwrap().source_hash());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
        }
        let app = Application::open(
            Config::parse_yaml(&raw).unwrap(),
            BackendConfig::Local {
                auth_dir,
                config_path: path.clone(),
            },
            ApplicationOptions {
                local_model: true,
                watch_interval: Duration::from_secs(3600),
                log_directory: Some(directory.path().join("logs")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let redis = Arc::new(RedisOutput::new(
            app.config.clone(),
            ManagementAuth::new(ManagementAuthConfig::default()),
            UsageOutput::default(),
        ));
        let routes = router(app.clone(), redis, None, Some("fixture-management".into()))
            .await
            .unwrap();
        let routes = finish_router(routes, app.config.clone(), false);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let shutdown = stop.clone().cancelled_owned();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                routes.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(shutdown)
            .await
        });
        let (headers, body) = wire(address, "/v8/management/server/server-id").await;
        let id = headers["x-cpa-server-id"].to_str().unwrap().to_owned();
        assert!(!uuid::Uuid::parse_str(&id).unwrap().is_nil());
        if explicit {
            assert_eq!(id, OLD);
        }
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"server-id": id})
        );
        for _ in 0..2 {
            for endpoint in [
                "/v8/management/config",
                "/v8/management/config/server/server-id",
                "/v8/management/config.yaml",
            ] {
                let (headers, body) = wire(address, endpoint).await;
                assert_eq!(headers["x-cpa-server-id"], id);
                assert_eq!(headers["etag"], expected_etag);
                assert_eq!(headers["cache-control"], "no-store");
                if endpoint.ends_with(".yaml") {
                    assert_eq!(
                        headers["content-type"],
                        if encoding == 0 {
                            "application/yaml; charset=utf-8"
                        } else {
                            "application/yaml; charset=utf-16"
                        }
                    );
                    assert_eq!(
                        &body[..if encoding == 0 { 3 } else { 2 }],
                        &raw[..if encoding == 0 { 3 } else { 2 }]
                    );
                    let suffix = encode(suffix, encoding);
                    assert!(body.ends_with(&suffix[if encoding == 0 { 3 } else { 2 }..]));
                    for retained in [
                        "# retained native fields Ω",
                        "# retained plugin fields Ω",
                        "stamp: 2026-01-02",
                        "binary: !!binary c2FmZQ==",
                        "auth_index: plugin-owned",
                        "auth_index: keep-on-read",
                    ] {
                        let retained = encode(retained, encoding);
                        let retained = &retained[if encoding == 0 { 3 } else { 2 }..];
                        assert!(
                            body.windows(retained.len())
                                .any(|window| window == retained)
                        );
                    }
                    let value = Config::document_value(&body).unwrap();
                    assert_eq!(value["server"]["server-id"], id);
                    let original = Config::document_value(&raw).unwrap();
                    assert_eq!(
                        value["plugins"]["configs"]["fixture"],
                        original["plugins"]["configs"]["fixture"]
                    );
                    assert_eq!(
                        value["plugins"]["configs"]["fixture"]["config"]["auth_index"],
                        "plugin-owned"
                    );
                    assert_eq!(
                        value["api-keys"]["gemini"][0]["keys"][0]["auth_index"],
                        "keep-on-read"
                    );
                    assert!(value.get("native").is_none());
                    let text = if encoding == 0 {
                        Cow::Borrowed(std::str::from_utf8(&body[3..]).unwrap())
                    } else {
                        Cow::Owned(
                            String::from_utf16(
                                &body[2..]
                                    .chunks_exact(2)
                                    .map(|unit| {
                                        if encoding == 1 {
                                            u16::from_le_bytes([unit[0], unit[1]])
                                        } else {
                                            u16::from_be_bytes([unit[0], unit[1]])
                                        }
                                    })
                                    .collect::<Vec<_>>(),
                            )
                            .unwrap(),
                        )
                    };
                    let archived = text.lines().find_map(|line| {
                        let entry = line.strip_prefix("# ")?;
                        Config::document_value(entry.as_bytes())
                            .ok()?
                            .get("native")
                            .cloned()
                    });
                    assert_eq!(archived.as_ref(), Some(&original["native"]));
                } else {
                    let value: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(
                        if endpoint.ends_with("server-id") {
                            &value
                        } else {
                            &value["server"]["server-id"]
                        },
                        &json!(id)
                    );
                }
                assert_eq!(std::fs::read(&path).unwrap(), raw);
            }
        }
        stop.cancel();
        server.await.unwrap().unwrap();
        app.shutdown().await.unwrap();
    }
}

struct DiskCommit {
    manager: ConfigManager,
    auth: ManagementAuth,
}
impl LegacyOperations for DiskCommit {
    fn decorate_config(&self, config: Value) -> Value {
        config
    }
    fn execute(
        &self,
        _: LegacyOperation,
        _: Request<Body>,
    ) -> Pin<Box<dyn Future<Output = http::Response<Body>> + Send + '_>> {
        panic!("only native config routes are used");
    }
    fn commit_config(
        &self,
        etag: Option<String>,
        bytes: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<ConfigSnapshot, ConfigWriteError>> + Send + '_>> {
        Box::pin(async move {
            let snapshot = self.manager.replace(etag.as_deref(), &bytes)?;
            self.auth.update(auth_config(LATER));
            Ok(snapshot)
        })
    }
}
fn auth_config(id: &str) -> ManagementAuthConfig {
    ManagementAuthConfig {
        available: true,
        env_secret: Some("fixture-management".into()),
        server_id: Some(id.into()),
        ..Default::default()
    }
}
fn authenticated(method: Method, path: &str, body: Body) -> Request<Body> {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", "Bearer fixture-management")
        .body(body)
        .unwrap();
    request
        .extensions_mut()
        .insert(ConnectInfo("127.0.0.1:1234".parse::<SocketAddr>().unwrap()));
    request
}

#[tokio::test]
async fn exact_committed_snapshot_overrides_frozen_and_stale_state_identity() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("config.yaml");
    let suffix = "---\n# untouched\nextra: second\n";
    std::fs::write(
        &path,
        format!("config-version: 8\nserver: {{port: 8317, server-id: {OLD}}}\n{suffix}"),
    )
    .unwrap();
    let manager = ConfigManager::open(&path).unwrap();
    let auth = ManagementAuth::new(auth_config(OLD));
    let operations = Arc::new(DiskCommit {
        manager: manager.clone(),
        auth: auth.clone(),
    });
    let routes = auth.protect(oxyproxy_api::http::legacy::routes(
        LegacyState::new(manager, operations).with_server_id(OLD),
    ));
    for (method, endpoint, body, expected) in [
        (
            Method::PUT,
            "/v8/management/config",
            json!({"config-version":8,"server":{"port":8317,"server-id":format!(" {} ", NEW.to_uppercase())}}),
            Some(NEW),
        ),
        (
            Method::PATCH,
            "/v8/management/config/server/server-id",
            Value::Null,
            None,
        ),
    ] {
        let response = routes
            .clone()
            .oneshot(authenticated(
                method,
                endpoint,
                Body::from(serde_json::to_vec(&body).unwrap()),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let id = response.headers()["x-cpa-server-id"]
            .to_str()
            .unwrap()
            .to_owned();
        assert!(!uuid::Uuid::parse_str(&id).unwrap().is_nil());
        if let Some(expected) = expected {
            assert_eq!(id, expected);
        } else {
            assert_ne!(id, OLD);
            assert_ne!(id, LATER);
        }
        let payload: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(payload["server-id"], id);
        let persisted = std::fs::read(&path).unwrap();
        assert!(persisted.ends_with(suffix.as_bytes()));
        assert_eq!(
            Config::document_value(&persisted).unwrap()["server"]["server-id"],
            id
        );
        let response = routes
            .clone()
            .oneshot(authenticated(
                Method::GET,
                "/v8/management/config.yaml",
                Body::empty(),
            ))
            .await
            .unwrap();
        assert_eq!(response.headers()["x-cpa-server-id"], id);
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .as_ref(),
            persisted
        );
    }
}

#[tokio::test]
async fn authentication_freezes_identity_and_rejects_unmarked_handler_header_overrides() {
    let auth = ManagementAuth::new(auth_config(OLD));
    let changed = auth.clone();
    let routes = auth.protect(Router::new().route(
        "/",
        axum::routing::get(move || {
            let changed = changed.clone();
            async move {
                changed.update(auth_config(LATER));
                ([("x-cpa-server-id", NEW)], "ok").into_response()
            }
        }),
    ));
    let response = routes
        .clone()
        .oneshot(authenticated(Method::GET, "/", Body::empty()))
        .await
        .unwrap();
    assert_eq!(response.headers()["x-cpa-server-id"], OLD);
    let response = routes
        .clone()
        .oneshot(authenticated(Method::GET, "/", Body::empty()))
        .await
        .unwrap();
    assert_eq!(response.headers()["x-cpa-server-id"], LATER);
    let mut denied = authenticated(Method::GET, "/", Body::empty());
    denied.headers_mut().remove("authorization");
    let response = routes.oneshot(denied).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert!(!response.headers().contains_key("x-cpa-server-id"));
}
