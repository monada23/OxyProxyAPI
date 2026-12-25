use axum::{
    Router,
    body::{Body, to_bytes},
};
use http::{Method, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    runtime::http::{finish_router, safe_mode::should_enable},
};
use serde_json::{Value, json};
use std::sync::{Arc, RwLock};
use tower::ServiceExt;

fn config(keys: &[&str]) -> Config {
    Config::parse_yaml(format!("api-keys: {}\n", serde_json::to_string(keys).unwrap()).as_bytes())
        .unwrap()
}

#[test]
fn startup_gate_matches_template_keys_and_source_execution_exceptions() {
    for key in [
        "your-api-key-1",
        "your-api-key-2",
        "your-api-key-3",
        " your-api-key-1 ",
    ] {
        let config = config(&[key]);
        assert!(should_enable(&config, false, false, false, false, false));
        assert!(should_enable(&config, false, true, true, false, false));
        for (command, tui, standalone, missing, home) in [
            (true, false, false, false, false),
            (false, true, false, false, false),
            (false, false, false, true, false),
            (false, false, false, false, true),
        ] {
            assert!(!should_enable(
                &config, command, tui, standalone, missing, home
            ));
        }
    }
    for keys in [
        vec![],
        vec!["YOUR-API-KEY-1"],
        vec!["your-api-key-4"],
        vec!["prefix-your-api-key-1"],
        vec!["your-api-key-1-suffix"],
    ] {
        assert!(!should_enable(
            &config(&keys),
            false,
            false,
            false,
            false,
            false
        ));
    }
}

async fn call(routes: &Router, method: Method, path: &str) -> axum::response::Response {
    routes
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn warnings_prefixes_configure_exception_cors_and_reload_have_source_behavior() {
    let config = Arc::new(RwLock::new(Arc::new(config(&[
        "your-api-key-3",
        " your-api-key-1 ",
        "your-api-key-3",
        "<not-a-template>",
    ]))));
    let routes = finish_router(
        Router::new().fallback(|| async { (StatusCode::ACCEPTED, "passed through") }),
        config.clone(),
        true,
    );
    for path in [
        "/",
        "/management.html",
        "/management.html?safe-mode=no",
        "/management.html?safe-mode=no&safe-mode=configure",
    ] {
        let response = call(&routes, Method::GET, path).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert_eq!(
            response.headers()["content-type"],
            "text/html; charset=utf-8"
        );
        assert!(!response.headers().contains_key("x-cpa-safe-mode"));
        let body = String::from_utf8(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(body.contains("Example API key detected"));
        assert!(body.contains("href=\"/management.html?safe-mode=configure\""));
        assert!(
            body.find("<li><code>your-api-key-3").unwrap()
                < body.find("<li><code>your-api-key-1").unwrap()
        );
        assert_eq!(body.matches("<li><code>your-api-key-3").count(), 1);
        assert!(!body.contains("not-a-template"));
        let response = call(&routes, Method::HEAD, path).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert!(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );
    }
    for prefix in [
        "/v1",
        "/v1beta",
        "/openai/v1",
        "/backend-api/codex",
        "/muse-code",
    ] {
        for path in [prefix.to_owned(), format!("{prefix}/models")] {
            for method in [Method::GET, Method::POST, Method::DELETE] {
                let response = call(&routes, method, &path).await;
                assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
                assert_eq!(response.headers()["x-cpa-safe-mode"], "example-api-key");
                assert_eq!(response.headers()["access-control-allow-origin"], "*");
                assert!(!response.headers().contains_key("x-cpa-server-id"));
                let body: Value = serde_json::from_slice(
                    &to_bytes(response.into_body(), usize::MAX).await.unwrap(),
                )
                .unwrap();
                assert_eq!(
                    body,
                    json!({"error":"unsafe_example_api_key","message":"Proxy API endpoints are disabled because api-keys contains template values. Open /management.html?safe-mode=configure, update api-keys in Management, then retry."})
                );
            }
            let response = call(&routes, Method::OPTIONS, &path).await;
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
            assert!(!response.headers().contains_key("x-cpa-safe-mode"));
        }
    }
    for path in [
        "/management.html?safe-mode=configure",
        "/management.html?safe-mode=%63onfigure",
        "/v10",
        "/v1beta-other",
        "/openai/v10",
        "/backend-api/codex-other",
        "/muse-codes",
        "/healthz",
        "/v8/management/config",
        "/v0/management/config",
    ] {
        assert_eq!(
            call(&routes, Method::GET, path).await.status(),
            StatusCode::ACCEPTED,
            "{path}"
        );
    }
    assert_eq!(
        call(&routes, Method::POST, "/").await.status(),
        StatusCode::ACCEPTED
    );
    *config.write().unwrap() = Arc::new(self::config(&["strong-fixture-key"]));
    assert_eq!(
        call(&routes, Method::GET, "/v1/models").await.status(),
        StatusCode::ACCEPTED
    );
    *config.write().unwrap() = Arc::new(self::config(&["your-api-key-2"]));
    assert_eq!(
        call(&routes, Method::GET, "/v1/models").await.status(),
        StatusCode::FORBIDDEN
    );
    let never_enabled = finish_router(
        Router::new().fallback(|| async { StatusCode::ACCEPTED }),
        config,
        false,
    );
    assert_eq!(
        call(&never_enabled, Method::GET, "/v1/models")
            .await
            .status(),
        StatusCode::ACCEPTED
    );
}

#[cfg(unix)]
mod native {
    use super::*;
    use std::{
        io::{Read, Write},
        net::{SocketAddr, TcpListener, TcpStream},
        process::{Child, Command, Stdio},
        time::{Duration, Instant},
    };

    struct Running(Child);
    impl Drop for Running {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    fn wire(address: SocketAddr, method: &str, path: &str, body: &str) -> String {
        let mut socket = TcpStream::connect_timeout(&address, Duration::from_secs(1)).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write!(socket, "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer fixture-management\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).unwrap();
        response
    }
    #[test]
    fn native_server_blocks_template_keys_then_releases_after_authenticated_config_commit() {
        let directory = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let path = directory.path().join("config.yaml");
        std::fs::create_dir(directory.path().join("static")).unwrap();
        std::fs::write(
            directory.path().join("static/management.html"),
            "<html>native fixture management</html>",
        )
        .unwrap();
        std::fs::write(&path, format!("host: 127.0.0.1\nport: {}\nauth-dir: {}\napi-keys: [your-api-key-1]\nremote-management:\n  disable-auto-update-panel: true\n", address.port(), directory.path().join("auth").display())).unwrap();
        let mut child = Running(
            Command::new(env!("CARGO_BIN_EXE_oxyproxy-api"))
                .current_dir(directory.path())
                .env_clear()
                .env("HOME", directory.path())
                .env("MANAGEMENT_PASSWORD", "fixture-management")
                .args(["-config", path.to_str().unwrap(), "-local-model"])
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                let mut stderr = String::new();
                child
                    .0
                    .stderr
                    .take()
                    .unwrap()
                    .read_to_string(&mut stderr)
                    .unwrap();
                panic!("native server exited {status}: {stderr}");
            }
            if TcpStream::connect_timeout(&address, Duration::from_millis(50)).is_ok() {
                break;
            }
            assert!(Instant::now() < deadline, "native server did not listen");
            std::thread::yield_now();
        }
        for path in ["/", "/management.html"] {
            let response = wire(address, "GET", path, "");
            assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
            assert!(response.contains("Example API key detected"));
            let head = wire(address, "HEAD", path, "");
            assert!(head.starts_with("HTTP/1.1 200 "));
            assert!(head.split_once("\r\n\r\n").unwrap().1.is_empty());
        }
        let configure = wire(address, "GET", "/management.html?safe-mode=configure", "");
        assert!(
            configure.contains("native fixture management"),
            "{configure}"
        );
        let blocked = wire(address, "GET", "/v1/models", "");
        assert!(blocked.starts_with("HTTP/1.1 403 "), "{blocked}");
        assert!(blocked.contains("x-cpa-safe-mode: example-api-key"));
        assert!(blocked.contains("unsafe_example_api_key"));
        let preflight = wire(address, "OPTIONS", "/v1/models", "");
        assert!(preflight.starts_with("HTTP/1.1 204 "), "{preflight}");
        assert!(!preflight.contains("x-cpa-safe-mode"));
        let update = wire(
            address,
            "PUT",
            "/v0/management/api-keys",
            r#"["strong-fixture-key"]"#,
        );
        assert!(update.starts_with("HTTP/1.1 200 "), "{update}");
        assert_eq!(
            Config::parse_yaml(&std::fs::read(&path).unwrap())
                .unwrap()
                .get("api-keys"),
            Some(&json!(["strong-fixture-key"]))
        );
        let deadline = Instant::now() + Duration::from_secs(15);
        let released = loop {
            let response = wire(address, "GET", "/v1/models", "");
            if !response.contains("x-cpa-safe-mode") {
                break response;
            }
            assert!(
                Instant::now() < deadline,
                "configuration did not reload: {response}"
            );
            std::thread::yield_now();
        };
        assert!(released.starts_with("HTTP/1.1 401 "), "{released}");
        let panel = wire(address, "GET", "/management.html", "");
        assert!(panel.contains("native fixture management"), "{panel}");
        assert!(
            Command::new("/bin/kill")
                .args(["-TERM", &child.0.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success());
                break;
            }
            assert!(Instant::now() < deadline, "native server did not drain");
            std::thread::yield_now();
        }
    }
}
