use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use oxyproxy_api::{
    runtime::wsrelay::{HTTPRequest, Manager, Message, Options, RelayError},
    transport::{
        ConnectionPool, ProxyConfig, Transport, TransportConfig, TransportProfile,
        TransportRequest, WebSocketUpgrade,
    },
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
use wreq::ws::{WebSocket, message::Message as Frame};

struct Relay {
    manager: Arc<Manager>,
    url: String,
    connected: tokio::sync::mpsc::UnboundedReceiver<String>,
    cancel: CancellationToken,
    server: tokio::task::JoinHandle<()>,
}
impl Relay {
    async fn new() -> Self {
        let (connected, notifications) = tokio::sync::mpsc::unbounded_channel();
        let manager = Manager::new(Options {
            provider_factory: Some(Arc::new(|headers, _| {
                Ok(headers
                    .get("x-provider")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or("aistudio-test")
                    .to_owned())
            })),
            on_connected: Some(Arc::new(move |provider| {
                connected.send(provider.into()).unwrap();
            })),
            ..Default::default()
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let routes = manager.routes();
        let server = tokio::spawn(async move {
            axum::serve(listener, routes)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await
                .unwrap();
        });
        Self {
            manager,
            url,
            connected: notifications,
            cancel,
            server,
        }
    }
    async fn connect(&mut self, provider: &str) -> WebSocket {
        let transport = Transport::new(TransportConfig::default()).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("x-provider", HeaderValue::from_str(provider).unwrap());
        let response = transport
            .websocket(
                TransportRequest {
                    method: Method::GET,
                    uri: self.url.parse().unwrap(),
                    headers,
                    body: Bytes::new(),
                    ordered_headers: Vec::new(),
                    profile: TransportProfile::Standard,
                    proxy: ProxyConfig::Direct,
                    tls: None,
                    pool: ConnectionPool::Disabled,
                    timeout: Some(Duration::from_secs(5)),
                },
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let WebSocketUpgrade::Connected { socket, .. } = response else {
            panic!("upgrade rejected");
        };
        assert_eq!(
            self.connected.recv().await.unwrap(),
            provider.to_lowercase()
        );
        socket
    }
    async fn stop(self) {
        self.manager.stop();
        self.cancel.cancel();
        self.server.await.unwrap();
    }
}
async fn send(socket: &mut WebSocket, id: &str, kind: &str, payload: Value) {
    socket
        .send(Frame::text(
            json!({"id":id,"type":kind,"payload":payload}).to_string(),
        ))
        .await
        .unwrap();
}
async fn receive(socket: &mut WebSocket) -> Value {
    loop {
        match socket.next().await.unwrap().unwrap() {
            Frame::Ping(data) => {
                socket.send(Frame::Pong(data)).await.unwrap();
            }
            Frame::Pong(_) => {}
            frame => return serde_json::from_slice(&frame.into_data()).unwrap(),
        }
    }
}
fn request() -> HTTPRequest {
    HTTPRequest {
        method: "POST".into(),
        url: "https://example.invalid/models/gemini:generateContent".into(),
        headers: HeaderMap::new(),
        body: Bytes::from_static(b"{}"),
    }
}
fn message(id: &str) -> Message {
    Message {
        id: id.into(),
        kind: "http_request".into(),
        payload: None,
    }
}

#[tokio::test]
async fn wsrelay_real_socket_correlation_duplicate_and_stream() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut relay = Relay::new().await;
        let mut socket = relay.connect("AIStudio-Test").await;
        let mut first = relay
            .manager
            .send(
                " AISTUDIO-TEST ",
                message("first"),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(receive(&mut socket).await["id"], "first");
        assert!(
            relay
                .manager
                .send("aistudio-test", message("first"), CancellationToken::new())
                .await
                .is_err()
        );
        let mut second = relay
            .manager
            .send("aistudio-test", message("second"), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(receive(&mut socket).await["id"], "second");
        send(
            &mut socket,
            "unknown",
            "http_response",
            json!({"body":"not correlated"}),
        )
        .await;
        send(
            &mut socket,
            "second",
            "http_response",
            json!({"body":"second"}),
        )
        .await;
        send(
            &mut socket,
            "first",
            "http_response",
            json!({"body":"first"}),
        )
        .await;
        assert_eq!(
            first.recv().await.unwrap().payload.unwrap()["body"],
            "first"
        );
        assert_eq!(
            second.recv().await.unwrap().payload.unwrap()["body"],
            "second"
        );
        assert!(first.recv().await.is_none());
        assert!(second.recv().await.is_none());
        let mut stream = relay
            .manager
            .stream("aistudio-test", request(), CancellationToken::new())
            .await
            .unwrap();
        let id = receive(&mut socket).await["id"]
            .as_str()
            .unwrap()
            .to_owned();
        send(
            &mut socket,
            &id,
            "stream_start",
            json!({"status":201,"headers":{"X-Multi":["one","two"]}}),
        )
        .await;
        send(&mut socket, &id, "stream_chunk", json!({"data":"usage"})).await;
        send(&mut socket, &id, "stream_end", json!({})).await;
        let start = stream.recv().await.unwrap();
        assert_eq!(start.kind, "stream_start");
        assert_eq!(start.status, StatusCode::CREATED);
        assert_eq!(start.headers.get_all("x-multi").iter().count(), 2);
        assert_eq!(stream.recv().await.unwrap().payload, "usage");
        assert_eq!(stream.recv().await.unwrap().kind, "stream_end");
        assert!(stream.recv().await.is_none());
        drop(socket);
        relay.stop().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wsrelay_cancel_full_buffer_does_not_evict_and_replacement_delivers_terminal() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut relay = Relay::new().await;
        let mut socket = relay.connect("aistudio-test").await;
        for replaced in [false, true] {
            let cancel = CancellationToken::new();
            let mut pending = relay
                .manager
                .send("aistudio-test", message("full"), cancel.clone())
                .await
                .unwrap();
            assert_eq!(receive(&mut socket).await["id"], "full");
            for n in 0..64 {
                send(
                    &mut socket,
                    "full",
                    "stream_chunk",
                    json!({"data":n.to_string()}),
                )
                .await;
            }
            send(&mut socket, "barrier", "ping", Value::Null).await;
            assert_eq!(receive(&mut socket).await["type"], "pong");
            if replaced {
                socket = relay.connect("aistudio-test").await;
            } else {
                cancel.cancel();
            }
            for n in 0..64 {
                let message = pending.recv().await.unwrap();
                assert_eq!(message.kind, "stream_chunk");
                assert_eq!(message.payload.unwrap()["data"], n.to_string());
            }
            if replaced {
                let error = pending.recv().await.unwrap();
                assert_eq!(error.kind, "error");
                assert!(
                    error.payload.unwrap()["error"]
                        .as_str()
                        .unwrap()
                        .contains("replaced")
                );
            }
            assert!(pending.recv().await.is_none());
        }
        let mut active = relay
            .manager
            .send("aistudio-test", message("new"), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(receive(&mut socket).await["id"], "new");
        send(&mut socket, "new", "stream_end", json!({})).await;
        assert_eq!(active.recv().await.unwrap().kind, "stream_end");
        drop(socket);
        relay.stop().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wsrelay_nonstream_retains_partial_usage_and_terminal_error_body() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut relay = Relay::new().await;
        let mut socket = relay.connect("aistudio-test").await;
        for mode in ["error", "http_response", "cancel", "closed"] {
            let manager = relay.manager.clone();
            let cancel = CancellationToken::new();
            let operation_cancel = cancel.clone();
            let task = tokio::spawn(async move {
                manager
                    .non_stream("aistudio-test", request(), operation_cancel)
                    .await
            });
            let outbound = receive(&mut socket).await;
            assert_eq!(outbound["payload"]["method"], "POST");
            assert_eq!(outbound["payload"]["body"], "{}");
            let id = outbound["id"].as_str().unwrap();
            send(&mut socket, id, "stream_start", json!({"status":201})).await;
            send(
                &mut socket,
                id,
                "stream_chunk",
                json!({"data":"{\"usageMetadata\":{\"totalTokenCount\":10}}"}),
            )
            .await;
            if mode == "cancel" || mode == "closed" {
                send(&mut socket, "barrier", "ping", Value::Null).await;
                assert_eq!(receive(&mut socket).await["type"], "pong");
                if mode == "cancel" {
                    cancel.cancel();
                } else {
                    relay.manager.stop();
                }
            } else {
                send(
                    &mut socket,
                    id,
                    mode,
                    if mode == "error" {
                        json!({"status":502,"error":"upstream disconnected"})
                    } else {
                        json!({"status":502,"body":"{\"error\":\"upstream failed\"}"})
                    },
                )
                .await;
            }
            let result = task.await.unwrap();
            if mode == "http_response" {
                let response = result.unwrap();
                assert_eq!(response.status, StatusCode::BAD_GATEWAY);
                assert_eq!(response.body, "{\"error\":\"upstream failed\"}");
                assert_eq!(
                    response.stream_body,
                    "{\"usageMetadata\":{\"totalTokenCount\":10}}"
                );
            } else {
                let failure = result.unwrap_err();
                let response = failure.response.unwrap();
                assert_eq!(response.status, StatusCode::CREATED);
                assert_eq!(
                    response.body,
                    "{\"usageMetadata\":{\"totalTokenCount\":10}}"
                );
            }
        }
        drop(socket);
        relay.stop().await;
    })
    .await
    .unwrap();
}

#[test]
fn wsrelay_credential_keeps_channel_identity_without_persistence() {
    use oxyproxy_api::runtime::credentials::synthesize_relay;
    let credential = synthesize_relay("aistudio-channel").unwrap();
    assert_eq!(credential.id.as_ref(), "aistudio-channel");
    assert_eq!(credential.provider.as_ref(), "aistudio");
    assert_eq!(credential.attributes["runtime_only"], "true");
    assert_eq!(credential.metadata["email"], "aistudio-channel");
    assert!(credential.file_name.is_empty());
    assert!(synthesize_relay("codex-file").is_none());
}

#[tokio::test]
async fn wsrelay_rejects_non_get_before_upgrade() {
    use tower::ServiceExt;
    let manager = Manager::new(Options::default());
    for method in [Method::POST, Method::HEAD] {
        let response = manager
            .routes()
            .oneshot(
                axum::http::Request::builder()
                    .method(method)
                    .uri("/v1/ws")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(response.headers()["allow"], "GET");
    }
}
