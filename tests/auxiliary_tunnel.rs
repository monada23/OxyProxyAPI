use ::http::{HeaderMap, Method};
use axum::{
    Router,
    extract::{Request, State},
    routing::any,
};
use bytes::Bytes;
use futures_util::StreamExt;
use oxyproxy_api::transport::{
    ConnectionPool, ProxyConfig, Transport, TransportConfig, TransportProfile, TransportRequest,
    WebSocketUpgrade,
};
use oxyproxy_api::{
    config,
    runtime::{self, tunnel},
};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use wreq::ws::message::Message;
#[tokio::test]
async fn native_tunnel_duplex_isolation_cancel_revocation_shutdown() {
    let hub = tunnel::Hub::new();
    hub.update_allowed_api_keys(&["a".into(), "b".into()]);
    let tasks = Arc::new(runtime::RuntimeTasks::default());
    let handler_tasks = tasks.clone();
    let routes = Router::new()
        .route(
            "/v1/tunnel",
            any(
                move |State(hub): State<Arc<tunnel::Hub>>, request: Request| {
                    let tasks = handler_tasks.clone();
                    async move { hub.handle(request, tasks).await }
                },
            ),
        )
        .with_state(hub.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    let transport = Transport::new(TransportConfig::default()).unwrap();
    macro_rules! connect {
        ($key:expr,$role:expr,$uuid:expr) => {{
            connect!(
                $key,
                $role,
                $uuid,
                "name=Device&type=test",
                HeaderMap::new()
            )
        }};
        ($key:expr,$role:expr,$uuid:expr,$identity:expr,$headers:expr) => {{
            let upgrade = transport
                .websocket(
                    TransportRequest {
                        method: Method::GET,
                        uri: format!(
                            "ws://{address}/v1/tunnel?key={}&role={}&{}&uuid={}",
                            $key, $role, $identity, $uuid
                        )
                        .parse()
                        .unwrap(),
                        headers: $headers,
                        ordered_headers: vec![],
                        body: Bytes::new(),
                        profile: TransportProfile::Standard,
                        proxy: ProxyConfig::Direct,
                        tls: None,
                        pool: ConnectionPool::Disabled,
                        timeout: None,
                    },
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let WebSocketUpgrade::Connected { socket, .. } = upgrade else {
                panic!("upgrade rejected")
            };
            socket
        }};
    }
    let mut client = connect!("a", "client", "c");
    let list = client.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&list.into_data()).unwrap(),
        serde_json::json!({"type":"server_list","servers":[]})
    );
    let mut remote = connect!(
        "a",
        "server",
        "s",
        "uuid=%GG&name=%GG&name=%20%E6%9C%8D%E5%8A%A1+%E5%99%A8%20&name=ignored&type=discarded;pair&type=%20%E9%9A%A7%E9%81%93%20&type=ignored&ignored=%FF",
        HeaderMap::new()
    );
    let online = client.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&online.into_data()).unwrap(),
        serde_json::json!({"type":"server_online","server":{"uuid":"s","name":"服务 器","type":"隧道"}})
    );
    let frame = Bytes::from_static(&[1, 237, 1, 1, b'c', b's', 0, 255]);
    client.send(Message::binary(frame.clone())).await.unwrap();
    assert_eq!(remote.next().await.unwrap().unwrap().into_data(), frame);
    let reply = Bytes::from_static(&[1, 1, 1, 1, b's', b'c', b'h', b'i']);
    remote.send(Message::binary(reply.clone())).await.unwrap();
    assert_eq!(client.next().await.unwrap().unwrap().into_data(), reply);
    let mut other = connect!("b", "client", "c");
    let _ = other.next().await.unwrap().unwrap();
    other.send(Message::binary(frame)).await.unwrap();
    let error = other.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&error.into_data()).unwrap()["code"],
        "target_not_found"
    );
    remote.close(1000, "cancel").await.unwrap();
    let offline = client.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&offline.into_data()).unwrap()["type"],
        "server_offline"
    );
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-tunnel-name",
        ::http::HeaderValue::from_bytes(" \u{a0}端末\u{a0} ".as_bytes()).unwrap(),
    );
    headers.insert(
        "x-tunnel-type",
        ::http::HeaderValue::from_bytes(" \u{a0}接続\u{a0} ".as_bytes()).unwrap(),
    );
    let mut header_remote = connect!(
        "a",
        "server",
        "h",
        "name=+&name=ignored&type=%20&type=ignored",
        headers
    );
    let online = client.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&online.into_data()).unwrap(),
        serde_json::json!({"type":"server_online","server":{"uuid":"h","name":"端末","type":"接続"}})
    );
    client
        .send(Message::text(r#"{"type":"list_servers"}"#))
        .await
        .unwrap();
    let list = client.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&list.into_data()).unwrap(),
        serde_json::json!({"type":"server_list","servers":[{"uuid":"h","name":"端末","type":"接続"}]})
    );
    let frame = Bytes::from_static(&[1, 237, 1, 1, b'c', b'h', 0, 255]);
    client.send(Message::binary(frame.clone())).await.unwrap();
    assert_eq!(
        header_remote.next().await.unwrap().unwrap().into_data(),
        frame
    );
    let reply = Bytes::from_static(&[1, 1, 1, 1, b'h', b'c', b'h', b'i']);
    header_remote
        .send(Message::binary(reply.clone()))
        .await
        .unwrap();
    assert_eq!(client.next().await.unwrap().unwrap().into_data(), reply);
    header_remote.close(1000, "cancel").await.unwrap();
    let offline = client.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&offline.into_data()).unwrap(),
        serde_json::json!({"type":"server_offline","server":{"uuid":"h","name":"端末","type":"接続"}})
    );
    // This is the same synchronous hook called by Application config publication, not peer traffic.
    hub.update_config(&config::Config::parse_yaml(b"api-keys: [b]\n").unwrap());
    let close = client.next().await.unwrap().unwrap();
    assert!(matches!(close,Message::Close(Some(frame)) if u16::from(frame.code.clone())==1008));
    hub.close();
    let close = other.next().await.unwrap().unwrap();
    assert!(matches!(close,Message::Close(Some(frame)) if u16::from(frame.code.clone())==1001));
    tasks.shutdown().await.unwrap();
    server.abort();
}
