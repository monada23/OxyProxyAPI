use http::HeaderMap;
use oxyproxy_api::{
    config::Config,
    core::coordinator::Coordinator,
    http::public::{responses::http::routes, state::PublicState},
    logging::{LogReader, Logger, LoggingConfig, RequestInfo},
    registry::ModelRegistry,
    runtime::RuntimeTasks,
    scheduler::{Scheduler, SchedulerConfig},
};
use serde_json::Value;
use std::{
    path::Path,
    sync::{Arc, RwLock},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

fn logger(directory: &Path) -> Arc<Logger> {
    Arc::new(Logger::new(LoggingConfig {
        request_log: true,
        commercial_mode: false,
        error_logs_max_files: 10,
        logs_max_total_size_mb: 0,
        directory: directory.into(),
        version: "websocket-test".into(),
    }))
}

#[tokio::test]
async fn websocket_turn_completion_cannot_finalize_connection_capture() {
    let directory = tempfile::tempdir().unwrap();
    let logger = logger(directory.path());
    let mut headers = HeaderMap::new();
    headers.insert("upgrade", http::HeaderValue::from_static("websocket"));
    let capture = logger
        .begin(RequestInfo::new(
            "/v1/responses".into(),
            "GET".into(),
            headers,
            "session-capture".into(),
        ))
        .unwrap()
        .unwrap();
    capture.defer_finish();
    capture
        .websocket_event("websocket.request", br#"{"type":"response.create"}"#)
        .unwrap();
    capture
        .append_response_chunk(b"synthetic-turn-body")
        .unwrap();
    assert!(logger.finish(&capture).await.unwrap().is_none());
    assert!(!capture.is_closed());
    capture
        .websocket_event("websocket.response", br#"{"type":"response.completed"}"#)
        .unwrap();
    capture.release_deferred_finish();
    let log = std::fs::read_to_string(logger.finish(&capture).await.unwrap().unwrap()).unwrap();
    assert!(log.contains("response.completed"));
    assert!(!log.contains("synthetic-turn-body"));
    assert!(logger.finish(&capture).await.unwrap().is_none());
}

#[tokio::test]
async fn downstream_websocket_download_contains_one_ordered_session_timeline() {
    let directory = tempfile::tempdir().unwrap();
    let logs = directory.path().join("logs");
    let logger = logger(&logs);
    let config = Arc::new(Config::parse_yaml(b"api-keys: [timeline-client-secret]\n").unwrap());
    let coordinator = Arc::new(Coordinator::new(
        config.clone(),
        Arc::new(Scheduler::new(SchedulerConfig::default())),
        Arc::new(ModelRegistry::default()),
        Arc::new(RuntimeTasks::default()),
    ));
    coordinator.set_logger(logger.clone());
    let state = Arc::new(PublicState {
        coordinator,
        logger,
        config: Arc::new(RwLock::new(config)),
        catalogs: Arc::new(oxyproxy_api::registry::catalog::Catalogs::embedded().unwrap()),
        home: None,
        plugins: Arc::new(RwLock::new(Arc::from([]))),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = routes(state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket.write_all(b"GET /v1/responses HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer timeline-client-secret\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n").await.unwrap();
    let mut handshake = Vec::new();
    while !handshake.ends_with(b"\r\n\r\n") {
        handshake.push(socket.read_u8().await.unwrap());
    }
    assert!(handshake.starts_with(b"HTTP/1.1 101"));
    let requests = [
        "not-json",
        r#"{"type":"response.interrupt"}"#,
        r#"{"type":"response.append","input":[]}"#,
    ];
    let mut timeline = Vec::new();
    for request in requests {
        write_frame(&mut socket, 1, request.as_bytes()).await;
        let response = read_text(&mut socket).await;
        let error: Value = serde_json::from_str(&response).unwrap();
        assert_eq!(error["type"], "error");
        timeline.push((request.to_owned(), response));
    }
    // Reauthentication still runs for each turn, without publishing synthetic POST logs.
    *state.config.write().unwrap() =
        Arc::new(Config::parse_yaml(b"api-keys: [changed-client-secret]\n").unwrap());
    let rejected = r#"{"type":"response.create","model":"private","input":[]}"#;
    write_frame(&mut socket, 1, rejected.as_bytes()).await;
    let response = read_text(&mut socket).await;
    assert_eq!(
        serde_json::from_str::<Value>(&response).unwrap()["status"],
        401
    );
    timeline.push((rejected.into(), response));
    assert!(
        !logs.exists(),
        "the open connection must not publish a partial log"
    );
    write_frame(&mut socket, 8, &[]).await;
    let mut end = Vec::new();
    socket.read_to_end(&mut end).await.unwrap();
    let path = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Ok(entries) = std::fs::read_dir(&logs) {
                let files: Vec<_> = entries
                    .map(|entry| entry.unwrap().path())
                    .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
                    .collect();
                if let [path] = files.as_slice() {
                    if std::fs::read_to_string(path)
                        .unwrap()
                        .contains("Event: websocket.close\n\n")
                    {
                        break path.clone();
                    }
                }
                assert!(
                    files.len() <= 1,
                    "expected one connection log, got {files:?}"
                );
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let filename = path.file_stem().unwrap().to_str().unwrap();
    let id = filename.rsplit('-').next().unwrap();
    let downloaded = LogReader::new(logs.clone(), true, false)
        .request_log(id)
        .unwrap();
    let log = std::fs::read_to_string(downloaded).unwrap();
    assert!(log.contains("Method: GET\nDownstream Transport: websocket"));
    assert_eq!(log.matches("=== WEBSOCKET TIMELINE ===").count(), 1);
    assert!(log.contains("Event: websocket.close\n"));
    assert!(!log.contains("=== REQUEST BODY ==="));
    assert!(!log.contains("=== RESPONSE BODY ==="));
    assert!(!log.contains("timeline-client-secret"));
    let mut remaining = log.split_once("=== WEBSOCKET TIMELINE ===").unwrap().1;
    for (request, response) in timeline {
        remaining = remaining
            .split_once("Event: websocket.request\n")
            .unwrap()
            .1;
        remaining = remaining.strip_prefix(&request).unwrap();
        remaining = remaining
            .split_once("Event: websocket.response\n")
            .unwrap()
            .1;
        remaining = remaining.strip_prefix(&response).unwrap();
    }
    assert_eq!(
        std::fs::read_dir(&logs)
            .unwrap()
            .filter(|entry| entry
                .as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "log"))
            .count(),
        1
    );
    server.abort();
    state.coordinator.tasks.join().await.unwrap();
}

async fn write_frame(socket: &mut TcpStream, opcode: u8, payload: &[u8]) {
    assert!(payload.len() < 126);
    let mask = [17, 23, 31, 47];
    socket
        .write_all(&[
            0x80 | opcode,
            0x80 | payload.len() as u8,
            mask[0],
            mask[1],
            mask[2],
            mask[3],
        ])
        .await
        .unwrap();
    let payload: Vec<_> = payload
        .iter()
        .enumerate()
        .map(|(index, byte)| byte ^ mask[index % 4])
        .collect();
    socket.write_all(&payload).await.unwrap();
}

async fn read_text(socket: &mut TcpStream) -> String {
    let mut header = [0; 2];
    socket.read_exact(&mut header).await.unwrap();
    assert_eq!(header[0] & 15, 1);
    let length = match header[1] & 127 {
        126 => usize::from(socket.read_u16().await.unwrap()),
        127 => usize::try_from(socket.read_u64().await.unwrap()).unwrap(),
        length => usize::from(length),
    };
    let mut payload = vec![0; length];
    socket.read_exact(&mut payload).await.unwrap();
    String::from_utf8(payload).unwrap()
}
