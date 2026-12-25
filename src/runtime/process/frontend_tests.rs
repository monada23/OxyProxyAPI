use super::*;
use crate::logging::{AppLogger, HomeAppForwarder, tracing::AppTracing};
use axum::{body::Body, extract::OriginalUri};
use serde_json::json;
use std::{collections::BTreeMap, sync::Mutex as StdMutex};
use tokio::{net::TcpListener, task::JoinHandle};
use tracing_subscriber::prelude::*;

const HTML: &[u8] =
    b"<!doctype html>\n<html><body>original fixture \xe4\xb8\xad\xe6\x96\x87</body></html>\n";
const FALLBACK_HTML: &[u8] = b"<!doctype html><title>unverified fallback fixture</title>";

struct Fixture {
    release: StdMutex<Value>,
    hits: StdMutex<Vec<(String, HeaderMap)>>,
}
struct Peer {
    base: String,
    fixture: Arc<Fixture>,
    task: JoinHandle<()>,
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Peer {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let fixture = Arc::new(Fixture {
            release: StdMutex::new(json!({"assets":[{
                "name":"Management.HTML", "browser_download_url":format!("{base}/download"),
                "digest":format!("sha256:{:X}", Sha256::digest(HTML))
            }]})),
            hits: StdMutex::new(Vec::new()),
        });
        let router = Router::new()
            .route("/{*path}", get(fixture_response))
            .with_state(fixture.clone());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self {
            base,
            fixture,
            task,
        }
    }
    fn paths(&self) -> Vec<String> {
        self.fixture
            .hits
            .lock()
            .unwrap()
            .iter()
            .map(|(path, _)| path.clone())
            .collect()
    }
}
async fn fixture_response(
    State(fixture): State<Arc<Fixture>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Response {
    fixture
        .hits
        .lock()
        .unwrap()
        .push((uri.path().to_owned(), headers));
    match uri.path() {
        "/metadata" | "/releases/latest" => {
            let release = fixture.release.lock().unwrap().clone();
            if release.is_null() {
                // Error bodies and their URLs must not reach ordinary updater logs.
                (
                    StatusCode::BAD_GATEWAY,
                    "Bearer private-fixture-token https://private.invalid/?token=secret",
                )
                    .into_response()
            } else {
                axum::Json(release).into_response()
            }
        }
        "/download" => (StatusCode::FOUND, [("location", "original")]).into_response(),
        "/original" => HTML.into_response(),
        "/fallback" => FALLBACK_HTML.into_response(),
        "/loop" => (StatusCode::FOUND, [("location", "/loop")]).into_response(),
        "/no-location" => StatusCode::FOUND.into_response(),
        "/oversize" => {
            Body::from_stream(futures_util::stream::iter((0..=MAX / 65536).map(|_| {
                Ok::<_, std::convert::Infallible>(Bytes::from_static(&[b'x'; 65536]))
            })))
            .into_response()
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}
fn frontend(directory: &Path) -> Arc<Frontend> {
    let config =
        Config::parse_yaml(b"proxy-url: direct\ngithub-token: private-fixture-token\n").unwrap();
    Frontend::new(
        Arc::new(RwLock::new(Arc::new(config))),
        Arc::new(Transport::new(Default::default()).unwrap()),
        &directory.join("config.yaml"),
        &Environment(BTreeMap::new()),
    )
}

#[tokio::test]
async fn release_redirect_persists_original_bytes_and_frontend_serves_get_only() {
    let peer = Peer::start().await;
    let directory = tempfile::tempdir().unwrap();
    let frontend = frontend(directory.path());
    let config = frontend.config.read().unwrap().clone();
    frontend
        .sync_asset(
            &config,
            &format!("{}/metadata", peer.base),
            Some(&format!("{}/fallback", peer.base)),
        )
        .await;
    assert_eq!(std::fs::read(&frontend.path).unwrap(), HTML);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        // Go's MkdirAll(0755) honors umask, unlike the asset's explicit Chmod(0644).
        let reference = directory.path().join("directory-mode-reference");
        std::fs::DirBuilder::new()
            .mode(0o755)
            .create(&reference)
            .unwrap();
        assert_eq!(
            std::fs::metadata(&frontend.path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o644
        );
        assert_eq!(
            std::fs::metadata(frontend.path.parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            std::fs::metadata(reference).unwrap().permissions().mode() & 0o777
        );
    }
    assert_eq!(peer.paths(), ["/metadata", "/download", "/original"]);
    let hits = peer.fixture.hits.lock().unwrap();
    for (_, headers) in hits.iter() {
        assert_eq!(headers["user-agent"], "CLIProxyAPI-management-updater");
        assert!(!headers.contains_key("authorization"));
    }
    assert_eq!(hits[0].1["accept"], "application/vnd.github+json");
    assert_eq!(hits[2].1["referer"], format!("{}/download", peer.base));
    drop(hits);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = frontend.routes();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    for method in [Method::GET, Method::HEAD, Method::POST, Method::TRACE] {
        let response = frontend
            .transport
            .send(TransportRequest {
                method: method.clone(),
                uri: format!("http://{address}/management.html").parse().unwrap(),
                headers: HeaderMap::new(),
                ordered_headers: vec![],
                body: Bytes::new(),
                profile: TransportProfile::Standard,
                proxy: ProxyConfig::Direct,
                tls: None,
                pool: ConnectionPool::Shared,
                timeout: Some(Duration::from_secs(2)),
            })
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.body, MAX).await.unwrap();
        if method == Method::GET {
            assert_eq!(response.status, StatusCode::OK);
            assert_eq!(response.headers["content-type"], "text/html; charset=utf-8");
            assert_eq!(response.headers["content-length"], HTML.len().to_string());
            assert_eq!(body.as_ref(), HTML);
        } else {
            assert_eq!(response.status, StatusCode::NOT_FOUND);
            assert!(!response.headers.contains_key("content-type"));
            assert!(!response.headers.contains_key("last-modified"));
            assert!(body.is_empty());
        }
    }
    server.abort();
    // A restart reads the persisted file; serving does not trigger another update.
    let reopened = self::frontend(directory.path());
    let response = serve(State(reopened), Request::new(Body::empty())).await;
    assert_eq!(
        axum::body::to_bytes(response.into_body(), MAX)
            .await
            .unwrap()
            .as_ref(),
        HTML
    );
    assert_eq!(peer.paths().len(), 3);
}

#[tokio::test]
async fn source_file_conditional_ranges_and_mime_over_http() {
    let directory = tempfile::tempdir().unwrap();
    let frontend = frontend(directory.path());
    std::fs::create_dir_all(frontend.path.parent().unwrap()).unwrap();
    std::fs::write(&frontend.path, HTML).unwrap();
    let modified = std::time::UNIX_EPOCH + Duration::from_secs(1_704_164_645);
    std::fs::File::options()
        .write(true)
        .open(&frontend.path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = frontend.routes();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    // Observed through net/http against the pinned Go Server, not a recorder's HEAD body.
    for (headers, status, body, content_range) in [
        (vec![], StatusCode::OK, HTML, None),
        (
            vec![("if-modified-since", "Mon, 01 Jan 2024 03:04:05 GMT")],
            StatusCode::OK,
            HTML,
            None,
        ),
        (
            vec![("if-modified-since", "Tue, 02 Jan 2024 03:04:05 GMT")],
            StatusCode::NOT_MODIFIED,
            &[][..],
            None,
        ),
        (
            vec![("range", "bytes=0-14")],
            StatusCode::PARTIAL_CONTENT,
            &HTML[..15],
            Some("bytes 0-14/66"),
        ),
        (
            vec![
                ("range", "bytes=0-14"),
                ("if-range", "Tue, 02 Jan 2024 03:04:05 GMT"),
            ],
            StatusCode::PARTIAL_CONTENT,
            &HTML[..15],
            Some("bytes 0-14/66"),
        ),
        (
            vec![
                ("range", "bytes=0-14"),
                ("if-range", "Mon, 01 Jan 2024 03:04:05 GMT"),
            ],
            StatusCode::OK,
            HTML,
            None,
        ),
        (
            vec![
                ("range", "bytes=0-14"),
                ("if-range", "Wed, 03 Jan 2024 03:04:05 GMT"),
            ],
            StatusCode::OK,
            HTML,
            None,
        ),
        (
            vec![("range", "bytes=0-14"), ("if-range", "\"not-an-etag\"")],
            StatusCode::OK,
            HTML,
            None,
        ),
        (
            vec![("range", "bytes=999-")],
            StatusCode::RANGE_NOT_SATISFIABLE,
            &b"invalid range: failed to overlap\n"[..],
            Some("bytes */66"),
        ),
    ] {
        let response = frontend
            .transport
            .send(TransportRequest {
                method: Method::GET,
                uri: format!("http://{address}/management.html?safe-mode=configure")
                    .parse()
                    .unwrap(),
                headers: headers
                    .into_iter()
                    .map(|(key, value)| {
                        (
                            http::header::HeaderName::from_static(key),
                            HeaderValue::from_static(value),
                        )
                    })
                    .collect(),
                ordered_headers: vec![],
                body: Bytes::new(),
                profile: TransportProfile::Standard,
                proxy: ProxyConfig::Direct,
                tls: None,
                pool: ConnectionPool::Shared,
                timeout: Some(Duration::from_secs(2)),
            })
            .await
            .unwrap();
        assert_eq!(response.status, status);
        assert_eq!(
            response
                .headers
                .get("content-range")
                .map(|v| v.to_str().unwrap()),
            content_range
        );
        if status == StatusCode::NOT_MODIFIED {
            assert!(!response.headers.contains_key("content-type"));
            assert!(!response.headers.contains_key("content-length"));
            assert!(!response.headers.contains_key("accept-ranges"));
        } else if status == StatusCode::RANGE_NOT_SATISFIABLE {
            assert_eq!(
                response.headers["content-type"],
                "text/plain; charset=utf-8"
            );
            assert_eq!(response.headers["x-content-type-options"], "nosniff");
            assert!(!response.headers.contains_key("last-modified"));
            assert!(!response.headers.contains_key("accept-ranges"));
        } else {
            assert_eq!(response.headers["content-type"], "text/html; charset=utf-8");
            assert_eq!(response.headers["content-length"], body.len().to_string());
            assert_eq!(response.headers["accept-ranges"], "bytes");
        }
        if status != StatusCode::RANGE_NOT_SATISFIABLE {
            assert_eq!(
                response.headers["last-modified"],
                "Tue, 02 Jan 2024 03:04:05 GMT"
            );
        }
        assert_eq!(
            axum::body::to_bytes(response.body, MAX)
                .await
                .unwrap()
                .as_ref(),
            body
        );
    }
    let response = frontend
        .transport
        .send(TransportRequest {
            method: Method::GET,
            uri: format!("http://{address}/management.html").parse().unwrap(),
            headers: [(
                http::header::RANGE,
                HeaderValue::from_static("bytes=0-2,10-12"),
            )]
            .into_iter()
            .collect(),
            ordered_headers: vec![],
            body: Bytes::new(),
            profile: TransportProfile::Standard,
            proxy: ProxyConfig::Direct,
            tls: None,
            pool: ConnectionPool::Shared,
            timeout: Some(Duration::from_secs(2)),
        })
        .await
        .unwrap();
    assert_eq!(response.status, StatusCode::PARTIAL_CONTENT);
    assert!(
        response.headers["content-type"]
            .to_str()
            .unwrap()
            .starts_with("multipart/byteranges; boundary=")
    );
    let bytes = axum::body::to_bytes(response.body, MAX).await.unwrap();
    let body = String::from_utf8_lossy(&bytes);
    assert!(body.contains("Content-Range: bytes 0-2/66\r\n"));
    assert!(body.contains("Content-Range: bytes 10-12/66\r\n"));
    assert!(body.contains("\r\n\r\n<!d\r\n"));
    assert!(body.contains("\r\n\r\nhtm\r\n"));
    server.abort();
}

#[tokio::test]
async fn source_ensure_throttle_digest_and_old_file_fallback_rules() {
    let peer = Peer::start().await;
    let directory = tempfile::tempdir().unwrap();
    let frontend = frontend(directory.path());
    // The local HTTP proxy answers only fixture metadata/assets; no external socket is opened.
    let mut config = (**frontend.config.read().unwrap()).clone();
    config.value["proxy-url"] = peer.base.clone().into();
    config.value["remote-management"]["panel-github-repository"] = "http://api.github.com".into();
    *frontend.config.write().unwrap() = Arc::new(config.clone());
    frontend.ensure().await;
    assert_eq!(std::fs::read(&frontend.path).unwrap(), HTML);
    frontend.ensure().await;
    assert_eq!(peer.paths().len(), 3, "30-second source throttle");
    *frontend.sync.lock().await = None;
    frontend.ensure().await;
    assert_eq!(
        peer.paths().len(),
        4,
        "matching digest skips asset download"
    );

    *peer.fixture.release.lock().unwrap() = Value::Null;
    *frontend.sync.lock().await = None;
    frontend
        .sync_asset(
            &config,
            &format!("{}/metadata", peer.base),
            Some(&format!("{}/fallback", peer.base)),
        )
        .await;
    assert_eq!(std::fs::read(&frontend.path).unwrap(), HTML);
    assert!(
        !peer.paths().contains(&"/fallback".to_owned()),
        "existing file survives release failure"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn fallback_and_digest_rejection_reach_real_app_logger_without_secrets() {
    // Tracing callsite interests are process-global; concurrent updater tests must not filter this capture.
    if std::env::var_os("OXY_PANEL_LOGGER_TEST_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime::process::frontend::tests::fallback_and_digest_rejection_reach_real_app_logger_without_secrets",
                "--nocapture",
            ])
            .env("OXY_PANEL_LOGGER_TEST_CHILD", "1")
            .status()
            .unwrap();
        assert!(status.success(), "isolated updater logging test failed");
        return;
    }
    let peer = Peer::start().await;
    let directory = tempfile::tempdir().unwrap();
    let frontend = frontend(directory.path());
    let config = frontend.config.read().unwrap().clone();
    let home = HomeAppForwarder::start(1);
    let logger =
        Arc::new(AppLogger::new(directory.path().join("logs"), true, 0, home.clone()).unwrap());
    let bridge = AppTracing::default();
    assert!(bridge.bind(logger.clone(), frontend.config.clone()));
    let (hook, guard) = logger.install_tui_hook();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(bridge));
    // Keep fixture setup and every updater poll in the same thread-local logging scope.
    let _dispatch_guard = tracing::dispatcher::set_default(&dispatch);
    *peer.fixture.release.lock().unwrap() = Value::Null;
    frontend
        .sync_asset(
            &config,
            &format!("{}/metadata", peer.base),
            Some(&format!("{}/fallback", peer.base)),
        )
        .await;
    assert_eq!(std::fs::read(&frontend.path).unwrap(), FALLBACK_HTML);
    assert_eq!(peer.paths(), ["/metadata", "/fallback"]);
    let log = std::fs::read_to_string(directory.path().join("logs/main.log")).unwrap();
    assert!(log.contains("management asset update failed"), "{log:?}");
    assert!(
        log.contains("fallback without digest verification"),
        "{log:?}"
    );
    assert!(
        !hook.drain().is_empty(),
        "updater warnings reach the TUI hook instead of stderr"
    );
    for secret in [
        "private-fixture-token",
        "private.invalid",
        "token=secret",
        &peer.base,
    ] {
        assert!(!log.contains(secret), "updater log exposed {secret}");
    }

    std::fs::remove_file(&frontend.path).unwrap();
    *frontend.sync.lock().await = None;
    *peer.fixture.release.lock().unwrap() = json!({"assets":[{
        "name":"management.html", "browser_download_url":format!("{}/download", peer.base),
        "digest":"sha256:wrong:still-wrong"
    }]});
    frontend
        .sync_asset(
            &config,
            &format!("{}/metadata", peer.base),
            Some(&format!("{}/fallback", peer.base)),
        )
        .await;
    assert!(
        !frontend.path.exists(),
        "untrusted digest is never persisted or replaced by fallback"
    );

    assert_eq!(
        peer.paths()
            .iter()
            .filter(|path| *path == "/fallback")
            .count(),
        1
    );
    let log = std::fs::read_to_string(directory.path().join("logs/main.log")).unwrap();
    assert!(log.contains("management asset digest mismatch"));
    drop(guard);
    home.stop().await;
}

#[tokio::test]
async fn redirect_limit_missing_location_and_asset_size_are_rejected() {
    let peer = Peer::start().await;
    let directory = tempfile::tempdir().unwrap();
    let frontend = frontend(directory.path());
    let config = frontend.config.read().unwrap().clone();
    let error = frontend
        .fetch(&format!("{}/loop", peer.base), &config, false)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("stopped after 10 redirects"));
    assert_eq!(peer.paths().len(), 10);
    let error = frontend
        .fetch(&format!("{}/no-location", peer.base), &config, false)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("302 Found"));
    let error = frontend
        .fetch(&format!("{}/oversize", peer.base), &config, false)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("failed to read management download body")
    );
}

#[tokio::test]
async fn fifteen_second_deadline_includes_body_read() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/slow", listener.local_addr().unwrap());
    let (ready, received) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = vec![0; 4096];
        assert!(socket.read(&mut request).await.unwrap() > 0);
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nx")
            .await
            .unwrap();
        ready.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    let directory = tempfile::tempdir().unwrap();
    let frontend = frontend(directory.path());
    let task = tokio::spawn(async move {
        let config = frontend.config.read().unwrap().clone();
        frontend.fetch(&url, &config, false).await
    });
    received.await.unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(15)).await;
    assert!(
        task.await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("timed out")
    );
    peer.abort();
}

#[test]
fn redirects_follow_go_domain_trust_and_referer_rules() {
    let mut headers = HeaderMap::new();
    for name in ["authorization", "www-authenticate", "cookie", "cookie2"] {
        headers.insert(name, HeaderValue::from_static("sensitive-fixture"));
    }
    headers.insert(
        "accept",
        HeaderValue::from_static("application/vnd.github+json"),
    );
    headers.insert(
        "user-agent",
        HeaderValue::from_static("CLIProxyAPI-management-updater"),
    );
    let mut previous = url::Url::parse("https://user:password@api.github.com/release").unwrap();
    let child = url::Url::parse("https://sub.api.github.com:8443/asset").unwrap();
    redirect_headers(&mut headers, "api.github.com", &mut previous, &child).unwrap();
    assert!(
        headers.contains_key("authorization"),
        "Go trusts subdomains regardless of port"
    );
    assert_eq!(headers["referer"], "https://api.github.com/release");
    let unrelated = url::Url::parse("https://notapi.github.com/asset").unwrap();
    let mut previous = child;
    redirect_headers(&mut headers, "api.github.com", &mut previous, &unrelated).unwrap();
    for name in ["authorization", "www-authenticate", "cookie", "cookie2"] {
        assert!(!headers.contains_key(name));
    }
    assert_eq!(headers["accept"], "application/vnd.github+json");
    let mut previous = unrelated;
    let original = url::Url::parse("https://api.github.com/release").unwrap();
    redirect_headers(&mut headers, "api.github.com", &mut previous, &original).unwrap();
    assert!(
        !headers.contains_key("authorization"),
        "returning to the original host does not restore credentials"
    );
    let mut previous = original;
    let downgrade = url::Url::parse("http://api.github.com/release").unwrap();
    redirect_headers(&mut headers, "api.github.com", &mut previous, &downgrade).unwrap();
    assert!(!headers.contains_key("referer"));
}

#[tokio::test]
async fn source_accepts_assets_without_published_digest() {
    let peer = Peer::start().await;
    peer.fixture.release.lock().unwrap()["assets"][0]["digest"] = "".into();
    let directory = tempfile::tempdir().unwrap();
    let frontend = frontend(directory.path());
    let config = frontend.config.read().unwrap().clone();
    frontend
        .sync_asset(
            &config,
            &format!("{}/metadata", peer.base),
            Some(&format!("{}/fallback", peer.base)),
        )
        .await;
    assert_eq!(std::fs::read(&frontend.path).unwrap(), HTML);
    assert_eq!(peer.paths(), ["/metadata", "/download", "/original"]);
}

#[test]
fn effective_panel_source_selects_official_default_without_changing_explicit_repositories() {
    let custom = "https://api.github.com/repos/example/custom-panel/releases/latest";
    for (repo, expected) in [
        ("", RELEASE),
        (" \t", RELEASE),
        ("not a URL", RELEASE),
        ("https://example.com/panel", RELEASE),
        ("https://github.com/router-for-me", RELEASE),
        (
            "https://github.com/router-for-me/Cli-Proxy-API-Management-Center",
            RELEASE,
        ),
        (
            "https://github.com/router-for-me/Cli-Proxy-API-Management-Center.git",
            RELEASE,
        ),
        (
            "https://api.github.com/repos/router-for-me/Cli-Proxy-API-Management-Center",
            RELEASE,
        ),
        (RELEASE, RELEASE),
        (
            "http://API.GITHUB.COM/repos/EXAMPLE/CUSTOM-PANEL/releases/latest/?source=panel#asset",
            "http://api.github.com/repos/EXAMPLE/CUSTOM-PANEL/releases/latest/?source=panel#asset",
        ),
        ("https://github.com/example/custom-panel.git", custom),
        (
            "http://api.github.com",
            "http://api.github.com/releases/latest",
        ),
    ] {
        assert_eq!(release_url(repo), expected, "repository {repo:?}");
    }
}

#[tokio::test]
async fn official_source_recovers_from_release_or_download_failure_and_preserves_cached_asset() {
    for download_failure in [false, true] {
        let peer = Peer::start().await;
        let directory = tempfile::tempdir().unwrap();
        let frontend = frontend(directory.path());
        let config = frontend.config.read().unwrap().clone();
        let release = peer.fixture.release.lock().unwrap().clone();
        let mut failure = Value::Null;
        if download_failure {
            failure = release.clone();
            failure["assets"][0]["browser_download_url"] =
                format!("{}/missing-asset", peer.base).into();
            failure["assets"][0]["digest"] = "".into();
        }
        let metadata = format!("{}/metadata", peer.base);
        let fallback = format!("{}/fallback", peer.base);
        *peer.fixture.release.lock().unwrap() = failure.clone();
        frontend
            .sync_asset(&config, &metadata, Some(&fallback))
            .await;
        assert_eq!(std::fs::read(&frontend.path).unwrap(), FALLBACK_HTML);
        let mut expected = vec!["/metadata"];
        if download_failure {
            expected.push("/missing-asset");
        }
        expected.push("/fallback");
        assert_eq!(peer.paths(), expected);

        *peer.fixture.release.lock().unwrap() = release;
        *frontend.sync.lock().await = None;
        frontend
            .sync_asset(&config, &metadata, Some(&fallback))
            .await;
        assert_eq!(std::fs::read(&frontend.path).unwrap(), HTML);
        expected.extend(["/metadata", "/download", "/original"]);
        assert_eq!(peer.paths(), expected);

        *peer.fixture.release.lock().unwrap() = failure;
        *frontend.sync.lock().await = None;
        frontend
            .sync_asset(&config, &metadata, Some(&fallback))
            .await;
        assert_eq!(std::fs::read(&frontend.path).unwrap(), HTML);
        expected.push("/metadata");
        if download_failure {
            expected.push("/missing-asset");
        }
        assert_eq!(peer.paths(), expected, "cached asset prevents fallback");
    }
}
