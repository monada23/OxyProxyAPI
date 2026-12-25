use chrono::{TimeZone, Utc};
use http::{HeaderMap, HeaderValue};
use oxyproxy_api::logging::{
    LogReader, Logger, LoggingConfig, RequestInfo, UpstreamRequest, enforce_size_limit,
    mask_header, mask_query, redact_credential_secrets, safe_diagnostic, safe_error_diagnostic,
};
use serde_json::Value;
use std::{fs, io::Write, path::Path};

fn logger(directory: &Path, enabled: bool) -> Logger {
    Logger::new(LoggingConfig {
        request_log: enabled,
        commercial_mode: false,
        error_logs_max_files: 2,
        logs_max_total_size_mb: 0,
        directory: directory.into(),
        version: "fixture-version".into(),
    })
}
fn info(url: &str) -> RequestInfo {
    let mut info = RequestInfo::new(
        url.into(),
        "POST".into(),
        HeaderMap::new(),
        "12345678".into(),
    );
    info.timestamp = Utc.with_ymd_and_hms(2026, 12, 3, 0, 0, 0).unwrap();
    info
}
fn upstream<'a>(body: &'a [u8], headers: &'a HeaderMap) -> UpstreamRequest<'a> {
    UpstreamRequest {
        url: "https://upstream.invalid/v1",
        method: "POST",
        headers,
        body,
        provider: "test",
        auth_id: "credential-id",
        auth_label: "",
        auth_type: "oauth",
        auth_value: "",
    }
}
fn oracle() -> Value {
    serde_json::from_str(include_str!("fixtures/compat/logging/logging.json")).unwrap()
}

#[test]
fn go_diagnostics_and_header_differential() {
    let oracle = oracle();
    assert_eq!(
        oracle["source_sha"],
        "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd"
    );
    for case in oracle["diagnostics"].as_array().unwrap() {
        let input = case["input"].as_str().unwrap();
        assert_eq!(safe_diagnostic(input), case["safe"]);
        assert_eq!(redact_credential_secrets(input), case["redacted"]);
        assert_eq!(safe_error_diagnostic(input), case["signals"]);
    }
    for case in oracle["headers"].as_array().unwrap() {
        assert_eq!(
            mask_header(
                case["key"].as_str().unwrap(),
                case["value"].as_str().unwrap()
            ),
            case["masked"]
        );
    }
    assert_eq!(
        mask_query("/v1?foo=ok&auth_token=abcdefghijklmnop&value=123456"),
        "/v1?foo=ok&auth_token=abcd...mnop&value=12...56"
    );
}

#[tokio::test]
async fn go_plain_format_and_filename_differential() {
    let directory = tempfile::tempdir().unwrap();
    let logger = logger(directory.path(), true);
    let mut request = info("/v1/chat/completions");
    request.headers.insert(
        "authorization",
        HeaderValue::from_static("Bearer abcdefghijklmnop"),
    );
    let capture = logger.begin(request).unwrap().unwrap();
    capture
        .append_request_chunk(br#"{"hello":"world"}"#)
        .unwrap();
    capture.request_body_complete();
    capture.response_metadata(200, &HeaderMap::new());
    capture.append_response_chunk(b"ok").unwrap();
    let path = logger.finish(&capture).await.unwrap().unwrap();
    assert_eq!(fs::read_to_string(path).unwrap(), oracle()["plain_log"]);
    let time = regex::Regex::new(r"\d{4}-\d{2}-\d{2}T\d{6}").unwrap();
    for case in oracle()["filenames"].as_array().unwrap() {
        let capture = logger
            .begin(info(case["url"].as_str().unwrap()))
            .unwrap()
            .unwrap();
        capture.request_body_complete();
        let path = logger.finish(&capture).await.unwrap().unwrap();
        assert_eq!(
            time.replace_all(
                path.file_name().unwrap().to_str().unwrap(),
                "2026-12-03T000000"
            ),
            case["filename"].as_str().unwrap()
        );
        assert_eq!(path.parent(), Some(directory.path()));
    }
}

#[tokio::test]
async fn go_deferred_attempt_format_and_local_error_isolation() {
    let directory = tempfile::tempdir().unwrap();
    let logger = logger(directory.path(), false);
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture.request_body_complete();
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        HeaderValue::from_static("Bearer abcdefghijklmnop"),
    );
    let attempt = capture
        .record_api_request(upstream(b"hello", &headers))
        .unwrap()
        .unwrap();
    attempt.response_metadata(502, &headers).unwrap();
    attempt.append_response_chunk(b"event: error").unwrap();
    attempt
        .append_response_chunk(br#"data: {"error":true}"#)
        .unwrap();
    attempt
        .record_error("dial https://user:password@localhost token=secret")
        .unwrap();
    capture.response_metadata(502, &HeaderMap::new());
    let path = logger.finish(&capture).await.unwrap().unwrap();
    let text = fs::read_to_string(path).unwrap();
    let response = text
        .split("=== API RESPONSE 1 ===")
        .nth(1)
        .unwrap()
        .split("=== RESPONSE ===")
        .next()
        .unwrap();
    let response = format!("=== API RESPONSE 1 ==={response}");
    let response = regex::Regex::new(r"Timestamp: [^\n]+")
        .unwrap()
        .replace_all(&response, "Timestamp: <TIME>");
    assert_eq!(
        response,
        oracle()["deferred_response"].as_str().unwrap().to_owned() + "\n\n"
    );
    assert!(!response.contains("dial "));
    assert!(text.contains("Error: dial https://[REDACTED]@localhost token=\"[REDACTED]\""));
    assert!(!text.contains("user:password"));
    assert!(capture.is_closed());
    attempt
        .append_response_chunk(b"late-worker-user-data")
        .unwrap();
    assert!(logger.finish(&capture).await.unwrap().is_none());
}

#[tokio::test]
async fn source_gating_success_cancellation_management_and_commercial() {
    let directory = tempfile::tempdir().unwrap();
    let logger = logger(directory.path(), false);
    for path in [
        "/management",
        "/management.html",
        "/v0/management/config",
        "/v8/management/config",
    ] {
        assert!(logger.begin(info(path)).unwrap().is_none());
    }
    let mut get = info("/v1/models");
    get.method = "GET".into();
    assert!(logger.begin(get).unwrap().is_none());
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture.append_response_chunk(&vec![b'x'; 2 << 20]).unwrap();
    assert!(logger.finish(&capture).await.unwrap().is_none());
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture.response_metadata(499, &HeaderMap::new());
    capture.record_api_error(499, "context canceled", true);
    assert!(logger.finish(&capture).await.unwrap().is_none());
    let mut config = LoggingConfig {
        request_log: true,
        commercial_mode: true,
        error_logs_max_files: 0,
        logs_max_total_size_mb: 0,
        directory: directory.path().into(),
        version: String::new(),
    };
    logger.configure(config.clone());
    assert!(logger.begin(info("/v1/responses")).unwrap().is_none());
    config.commercial_mode = false;
    config.request_log = false;
    logger.configure(config);
    let mut disabled = info("/v1/responses");
    disabled.deferred_capture_disabled = true;
    let capture = logger.begin(disabled).unwrap().unwrap();
    assert!(
        capture
            .record_api_request(upstream(b"not captured", &HeaderMap::new()))
            .unwrap()
            .is_none()
    );
    capture.response_metadata(502, &HeaderMap::new());
    assert!(logger.finish(&capture).await.unwrap().is_some());
}

#[tokio::test]
async fn bounded_attempts_spooling_cleanup_and_pending_replacement() {
    let directory = tempfile::tempdir().unwrap();
    let logger = logger(directory.path(), false);
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture
        .append_request_chunk(&vec![b'Q'; (1 << 20) + 1])
        .unwrap();
    capture.request_body_complete();
    assert!(
        fs::read_dir(directory.path()).unwrap().any(|entry| entry
            .unwrap()
            .file_type()
            .unwrap()
            .is_dir())
    );
    let headers = HeaderMap::new();
    let old = capture
        .record_api_websocket_request(upstream(b"old", &headers))
        .unwrap()
        .unwrap();
    let replacement = capture
        .record_websocket_upgrade_rejection(
            upstream(b"replacement", &headers),
            400,
            &headers,
            b"rejected",
        )
        .unwrap()
        .unwrap();
    old.append_response_chunk(b"stale response must not enter replacement")
        .unwrap();
    replacement
        .append_response_chunk(&vec![b'R'; 128 << 10])
        .unwrap();
    for _ in 1..20 {
        if let Some(attempt) = capture
            .record_api_request(upstream(b"retry", &headers))
            .unwrap()
        {
            attempt.response_metadata(502, &headers).unwrap();
            attempt
                .append_response_chunk(&vec![b'S'; 80 << 10])
                .unwrap();
        }
    }
    capture.response_metadata(502, &headers);
    let path = logger.finish(&capture).await.unwrap().unwrap();
    let text = fs::read_to_string(path).unwrap();
    assert!(text.contains("replacement"));
    assert!(!text.contains("stale response"));
    assert!(text.contains("API RESPONSE BODY TRUNCATED"));
    assert!(text.contains("API RESPONSE ATTEMPTS TRUNCATED: omitted 4 additional attempt(s)"));
    assert_eq!(
        fs::read_dir(directory.path())
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().file_type().unwrap().is_dir())
            .count(),
        0
    );
}

#[tokio::test]
async fn full_stream_attempt_binding_redactions_and_concurrent_collision() {
    let directory = tempfile::tempdir().unwrap();
    let logger = logger(directory.path(), true);
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture.add_redaction("session-secret");
    capture.request_body_complete();
    let headers = HeaderMap::new();
    let first = capture
        .record_api_request(upstream(b"session-secret", &headers))
        .unwrap()
        .unwrap();
    let second = capture
        .record_api_request(upstream(b"second", &headers))
        .unwrap()
        .unwrap();
    first.response_metadata(200, &headers).unwrap();
    second.response_metadata(200, &headers).unwrap();
    first.append_response_chunk(b"first-worker").unwrap();
    second.append_response_chunk(b"second-worker").unwrap();
    capture.set_streaming(true);
    capture.append_response_chunk(b"session-").unwrap();
    capture.append_response_chunk(b"secret").unwrap();
    let path = logger.finish(&capture).await.unwrap().unwrap();
    let text = fs::read_to_string(path).unwrap();
    assert!(!text.contains("session-secret"));
    assert!(text.ends_with("[REDACTED]"));
    let (one, two) = text.split_once("=== API RESPONSE 2 ===").unwrap();
    assert!(one.contains("first-worker"));
    assert!(!one.contains("second-worker"));
    assert!(two.contains("second-worker"));
    let a = logger.begin(info("/v1/responses")).unwrap().unwrap();
    let b = logger.begin(info("/v1/responses")).unwrap().unwrap();
    let (a, b) = tokio::join!(logger.finish(&a), logger.finish(&b));
    assert_ne!(a.unwrap().unwrap(), b.unwrap().unwrap());
}

#[test]
fn app_cursor_partial_lines_rotation_truncation_and_traversal() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("main.log");
    fs::write(
        &path,
        "[2026-12-03 00:00:01] a\n[2026-12-03 00:00:02] b\npartial",
    )
    .unwrap();
    let reader = LogReader::new(directory.path().into(), false, true);
    let first = reader.read("", "1", "").unwrap();
    assert_eq!(first.lines, ["[2026-12-03 00:00:02] b"]);
    let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(b" complete\n").unwrap();
    drop(file);
    let next = reader.read("", "", &first.next_cursor).unwrap();
    assert_eq!(next.lines, ["partial complete"]);
    fs::rename(&path, directory.path().join("main.log.1")).unwrap();
    fs::write(&path, "new line\n").unwrap();
    let rotated = reader.read("", "", &next.next_cursor).unwrap();
    assert_eq!(rotated.lines, ["new line"]);
    assert!(!rotated.cursor_reset);
    fs::write(&path, "replacement\n").unwrap();
    let reset = reader.read("", "1", &rotated.next_cursor).unwrap();
    assert!(reset.cursor_reset);
    assert_eq!(reset.lines, ["replacement"]);
    assert_eq!(
        reader.error_log("../error-secret.log").unwrap_err().status,
        400
    );
    assert_eq!(reader.request_log("a/b").unwrap_err().status, 400);
    assert_eq!(reader.delete_app_logs().unwrap(), 1);
    assert_eq!(fs::read(&path).unwrap(), b"");
}

#[test]
fn cleanup_does_not_touch_spools_nonlogs_or_protected_main() {
    let directory = tempfile::tempdir().unwrap();
    fs::write(directory.path().join("main.log"), [b'm'; 32]).unwrap();
    fs::write(directory.path().join("old.log"), [b'o'; 32]).unwrap();
    fs::write(directory.path().join("credential.json"), b"secret").unwrap();
    fs::create_dir(directory.path().join("request-log-parts-retained")).unwrap();
    assert_eq!(
        enforce_size_limit(directory.path(), 1, Some(Path::new("main.log"))).unwrap(),
        1
    );
    assert!(directory.path().join("main.log").exists());
    assert!(directory.path().join("credential.json").exists());
    assert!(directory.path().join("request-log-parts-retained").exists());
}

#[tokio::test]
async fn app_cleanup_protects_only_active_main_and_keeps_newer_errors_after_disable() {
    use oxyproxy_api::logging::{AppLogger, HomeAppForwarder};
    use std::{
        fs::FileTimes,
        sync::Arc,
        time::{Duration, UNIX_EPOCH},
    };

    let directory = tempfile::tempdir().unwrap();
    let log_directory = directory.path().join("logs");
    let main = log_directory.join("main.log");
    let error = log_directory.join("error-newer.log");
    let forwarder = HomeAppForwarder::start(0);
    let app = Arc::new(AppLogger::new(log_directory.clone(), true, 1, forwarder.clone()).unwrap());
    let main_file = fs::OpenOptions::new().write(true).open(&main).unwrap();
    main_file.set_len(10 << 20).unwrap();
    main_file
        .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(1)))
        .unwrap();
    let displaced = directory.path().join("logs-away");
    fs::rename(&log_directory, &displaced).unwrap();
    fs::write(&log_directory, b"not a directory").unwrap();
    let rotation = app.write_line(b"rotation must fail without changing the selected sink\n");
    fs::remove_file(&log_directory).unwrap();
    fs::rename(&displaced, &log_directory).unwrap();
    assert!(rotation.is_err());
    assert_eq!(app.cleanup().unwrap(), 0);
    assert!(main.exists());

    app.configure(log_directory.clone(), false, 1).unwrap();
    fs::write(&error, b"retain newer diagnostic").unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&error)
        .unwrap()
        .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(2)))
        .unwrap();
    let logger = Arc::new(Logger::new(LoggingConfig {
        request_log: false,
        commercial_mode: false,
        error_logs_max_files: 2,
        logs_max_total_size_mb: 1,
        directory: log_directory,
        version: "fixture-version".into(),
    }));
    let stop = tokio_util::sync::CancellationToken::new();
    let cleaner = logger.start_cleaner(app.clone(), stop.clone());
    let cleaned = tokio::time::timeout(Duration::from_secs(2), async {
        while tokio::fs::try_exists(&main).await.unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    stop.cancel();
    cleaner.await.unwrap();
    cleaned.expect("initial cleaner tick did not remove inactive main.log");
    assert!(!main.exists());
    assert_eq!(fs::read(&error).unwrap(), b"retain newer diagnostic");

    let invalid_directory = directory.path().join("not-a-directory");
    fs::write(&invalid_directory, b"leave intact").unwrap();
    assert!(app.configure(invalid_directory.clone(), true, 1).is_err());
    assert_eq!(fs::read(&invalid_directory).unwrap(), b"leave intact");
    assert_eq!(app.cleanup().unwrap(), 0);
    app.configure(invalid_directory, false, 1).unwrap();
    assert!(app.cleanup().is_err());
    forwarder.stop().await;
}

#[tokio::test]
async fn go_upstream_request_and_error_summary_differential() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/logging/helpers.json")).unwrap();
    for case in fixture["error_bodies"].as_array().unwrap() {
        assert_eq!(
            oxyproxy_api::logging::summarize_error_body(
                case["content_type"].as_str().unwrap(),
                case["body"].as_str().unwrap().as_bytes()
            ),
            case["summary"]
        );
    }
    let directory = tempfile::tempdir().unwrap();
    let logger = logger(directory.path(), true);
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture.request_body_complete();
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        HeaderValue::from_static("Bearer abcdefghijklmnop"),
    );
    let mut request = upstream(b"hello", &headers);
    request.auth_label = "primary";
    request.auth_type = "api_key";
    request.auth_value = "1234567890";
    capture.record_api_request(request).unwrap();
    let path = logger.finish(&capture).await.unwrap().unwrap();
    let text = fs::read_to_string(path).unwrap();
    let section = "=== API REQUEST 1 ===".to_owned()
        + text
            .split("=== API REQUEST 1 ===")
            .nth(1)
            .unwrap()
            .split("=== RESPONSE ===")
            .next()
            .unwrap();
    let timestamp = regex::Regex::new(r"Timestamp: [^\n]+").unwrap();
    let expected = fixture["request"].as_str().unwrap().to_owned() + "\n";
    assert_eq!(
        timestamp.replace_all(&section, "Timestamp: <TIME>"),
        timestamp.replace_all(&expected, "Timestamp: <TIME>")
    );
}

#[test]
fn go_management_tail_legacy_count_and_cursor_fingerprint_differential() {
    use base64::Engine;
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/logging/management.json")).unwrap();
    let directory = tempfile::tempdir().unwrap();
    fs::write(
        directory.path().join("main.log"),
        fixture["input"].as_str().unwrap(),
    )
    .unwrap();
    let reader = LogReader::new(directory.path().into(), false, true);
    let tail = reader.read("", "1", "").unwrap();
    assert_eq!(
        serde_json::to_value(tail.lines).unwrap(),
        fixture["tail_lines"]
    );
    let cursor: Value = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(tail.next_cursor)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(cursor["offset"], fixture["tail_offset"]);
    assert_eq!(cursor["fingerprint"], fixture["fingerprint"]);
    let legacy = reader.read("1", "1", "").unwrap();
    assert_eq!(
        serde_json::to_value(legacy.lines).unwrap(),
        fixture["legacy_lines"]
    );
    assert_eq!(
        legacy.line_count as u64,
        fixture["legacy_count"].as_u64().unwrap()
    );
}

#[tokio::test]
async fn concrete_home_request_app_push_and_disconnected_authority() {
    use oxyproxy_api::logging::{AppEntry, AppLogger, HomeAppForwarder};
    use oxyproxy_api::{
        home::{
            HomeClient, HomeConfig,
            resp::{Connection, Frame},
        },
        transport::Transport,
    };
    use std::{collections::BTreeMap, sync::Arc};
    use tokio::io::AsyncWriteExt;
    use tokio_util::sync::CancellationToken;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let peer_stop = stop.clone();
    let (sent, mut received) = tokio::sync::mpsc::channel::<(String, Vec<u8>)>(8);
    let peer = tokio::spawn(async move {
        let mut workers = tokio::task::JoinSet::new();
        loop {
            let accepted = tokio::select! { _=peer_stop.cancelled()=>break,accepted=listener.accept()=>accepted.unwrap() };
            let sent = sent.clone();
            let stop = peer_stop.clone();
            workers.spawn(async move {
                let mut connection=Connection::new(accepted.0);
                loop {
                    let frame=tokio::select! { _=stop.cancelled()=>break,frame=connection.receive()=>match frame {Ok(frame)=>frame,Err(_)=>break} };
                    let Frame::Array(Some(arguments))=frame else {panic!("expected RESP command")};
                    let arguments=arguments.into_iter().map(|v|v.bytes().unwrap().unwrap()).collect::<Vec<_>>();
                    match arguments[0].as_ref() {
                        b"GET"=>connection.stream.write_all(b"$3\r\n{}\n\r\n").await.unwrap(),
                        b"SUBSCRIBE"=>connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(),
                        b"PING"=>connection.stream.write_all(b"+PONG\r\n").await.unwrap(),
                        b"RPUSH"=> {
                            sent.send((String::from_utf8(arguments[1].to_vec()).unwrap(),arguments[2].to_vec())).await.unwrap();
                            connection.stream.write_all(b":1\r\n").await.unwrap();
                        }
                        _=>panic!("unexpected command: {:?}",arguments),
                    }
                }
            });
        }
        while workers.join_next().await.is_some() {}
    });
    let transport = Arc::new(Transport::new(Default::default()).unwrap());
    let home = HomeClient::new(HomeConfig::new(address.to_string()), transport);
    let (ready, started) = tokio::sync::oneshot::channel();
    let subscription = tokio::spawn(home.clone().run_subscription(
        stop.child_token(),
        |_| async { Ok(()) },
        move || {
            ready.send(()).unwrap();
        },
    ));
    started.await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    let logger = logger(directory.path(), true);
    logger.set_home(Some(home.clone()));
    let mut request = info("/v1/responses");
    request.headers.insert(
        "authorization",
        HeaderValue::from_static("Bearer abcdefghijklmnop"),
    );
    let capture = logger.begin(request).unwrap().unwrap();
    capture.request_body_complete();
    capture.append_response_chunk(b"home response").unwrap();
    assert!(logger.finish(&capture).await.unwrap().is_none());
    let (queue, raw) = received.recv().await.unwrap();
    assert_eq!(queue, "request-log");
    let payload: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(payload["request_id"], "12345678");
    assert_eq!(
        payload["headers"]["Authorization"][0],
        "Bearer abcdefghijklmnop"
    );
    assert!(
        payload["request_log"]
            .as_str()
            .unwrap()
            .contains("Bearer abcd...mnop")
    );
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
    let mut disabled = LoggingConfig {
        request_log: false,
        commercial_mode: false,
        error_logs_max_files: 10,
        logs_max_total_size_mb: 0,
        directory: directory.path().into(),
        version: "test".into(),
    };
    logger.configure(disabled.clone());
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture.response_metadata(502, &HeaderMap::new());
    assert_eq!(logger.finish(&capture).await.unwrap(), None);
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
    disabled.request_log = true;
    logger.configure(disabled);
    let forwarder = HomeAppForwarder::start(8);
    forwarder.bind(home.clone());
    let app = AppLogger::new(directory.path().into(), true, 0, forwarder.clone()).unwrap();
    app.emit(&AppEntry {
        timestamp: Utc::now(),
        level: "info",
        message: "source-compatible app log",
        request_id: "full-request-id",
        caller: None,
        fields: &BTreeMap::new(),
    })
    .unwrap();
    let (queue, raw) = received.recv().await.unwrap();
    assert_eq!(queue, "app-log");
    let payload: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(payload["request_id"], "full-request-id");
    assert_eq!(payload["level"], "info");
    assert!(
        payload["line"]
            .as_str()
            .unwrap()
            .contains("source-compatible app log")
    );
    forwarder.stop().await;
    home.close();
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture.response_metadata(502, &HeaderMap::new());
    assert!(logger.finish(&capture).await.unwrap().is_none());
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    stop.cancel();
    let _ = subscription.await;
    peer.await.unwrap();
}

#[tokio::test]
async fn disable_reload_discards_inflight_full_log_and_compressed_error_body_decodes() {
    let directory = tempfile::tempdir().unwrap();
    let logger = logger(directory.path(), true);
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture
        .append_request_chunk(b"sensitive inflight body")
        .unwrap();
    logger.configure(LoggingConfig {
        request_log: false,
        commercial_mode: false,
        error_logs_max_files: 2,
        logs_max_total_size_mb: 0,
        directory: directory.path().into(),
        version: "fixture-version".into(),
    });
    capture.response_metadata(502, &HeaderMap::new());
    assert!(logger.finish(&capture).await.unwrap().is_none());
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture.request_body_complete();
    let mut headers = HeaderMap::new();
    headers.insert("content-encoding", HeaderValue::from_static("gzip"));
    capture.response_metadata(502, &headers);
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(b"upstream error detail").unwrap();
    capture
        .append_response_chunk(&encoder.finish().unwrap())
        .unwrap();
    let path = logger.finish(&capture).await.unwrap().unwrap();
    assert!(
        fs::read_to_string(path)
            .unwrap()
            .ends_with("Body:\nupstream error detail\n")
    );
}

#[tokio::test]
async fn websocket_timeline_preserves_event_order_and_omits_http_body_sections() {
    let directory = tempfile::tempdir().unwrap();
    let logger = logger(directory.path(), true);
    let capture = logger.begin(info("/v1/responses")).unwrap().unwrap();
    capture
        .websocket_event("websocket.request", b"client turn")
        .unwrap();
    let headers = HeaderMap::new();
    let attempt = capture
        .record_api_websocket_request(upstream(b"upstream turn", &headers))
        .unwrap()
        .unwrap();
    attempt.response_metadata(101, &headers).unwrap();
    attempt.append_response_chunk(b"upstream output").unwrap();
    capture
        .websocket_event("websocket.response", b"client output")
        .unwrap();
    let path = logger.finish(&capture).await.unwrap().unwrap();
    let text = fs::read_to_string(path).unwrap();
    assert!(text.contains("Downstream Transport: websocket\nUpstream Transport: websocket\n"));
    assert!(!text.contains("=== REQUEST BODY ==="));
    assert!(!text.contains("=== RESPONSE ==="));
    let request = text.find("Event: api.websocket.request").unwrap();
    let handshake = text.find("Event: api.websocket.handshake").unwrap();
    let response = text.find("Event: api.websocket.response").unwrap();
    assert!(request < handshake && handshake < response);
}
