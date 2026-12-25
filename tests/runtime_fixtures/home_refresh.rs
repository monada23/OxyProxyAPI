use bytes::Bytes;
use oxyproxy_api::{
    core::{CredentialSnapshot, ProxyConnectionPoolOverride},
    home::{
        HomeClient, HomeConfig,
        resp::{Connection, Frame},
    },
    transport::Transport,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn home_refresh_preserves_authoritative_metadata_and_token_fences() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let stop = CancellationToken::new();
    let peer_stop = stop.clone();
    let peer = tokio::spawn(async move {
        let mut clients = tokio::task::JoinSet::new();
        loop {
            let stream = tokio::select! {
                _ = peer_stop.cancelled() => break,
                accepted = listener.accept() => accepted.unwrap().0,
            };
            let cancel = peer_stop.clone();
            clients.spawn(async move {
                let mut connection = Connection::new(stream);
                loop {
                    let frame = tokio::select! {
                        _ = cancel.cancelled() => break,
                        frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => break },
                    };
                    let Frame::Array(Some(args)) = frame else { panic!("expected RESP command") };
                    let args = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect::<Vec<_>>();
                    let body = match args[0].as_ref() {
                        b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                        b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                        b"GET" if args[1] == "config" => Bytes::from_static(b"port: 8317\n"),
                        b"GET" => {
                            let request: Value = serde_json::from_slice(&args[1]).unwrap();
                            assert_eq!(request["type"], "refresh");
                            assert_eq!(request["access_token_sha256"], format!("{:x}", Sha256::digest(b"old-token")));
                            let mut auth = json!({"id":"credential.json","provider":"claude","generation":7,"credential_version":5,"status":"active","attributes":{"home":"authoritative"},"metadata":{"access_token":"rotated-token","unknown":{"nested":true}}});
                            match request["auth_index"].as_str().unwrap() {
                                "wrapped" => auth["proxy_connection_pool"] = json!({"enabled":false,"idle-conn-timeout":" 5m ","max-idle-conns-per-host":0}),
                                "raw" => auth["proxy_connection_pool"] = json!({}),
                                _ => {}
                            }
                            let reply = match request["auth_index"].as_str().unwrap() {
                                "wrapped" => json!({"auth":auth,"auth_index":"returned-index"}),
                                "raw" => auth,
                                "f8283fa3c9ece54a" => auth,
                                index => panic!("unexpected auth index {index}"),
                            };
                            Bytes::from(serde_json::to_vec(&reply).unwrap())
                        }
                        _ => panic!("unexpected Home command {args:?}"),
                    };
                    let mut wire = format!("${}\r\n", body.len()).into_bytes();
                    wire.extend_from_slice(&body);
                    wire.extend_from_slice(b"\r\n");
                    connection.stream.write_all(&wire).await.unwrap();
                }
            });
        }
        clients.abort_all();
        while clients.join_next().await.is_some() {}
    });
    let mut config = HomeConfig::new(authority);
    config.cluster_discovery = false;
    let client = HomeClient::new(
        config,
        Arc::new(Transport::new(Default::default()).unwrap()),
    );
    let subscription = client.clone();
    let cancel = CancellationToken::new();
    let subscription_cancel = cancel.clone();
    let (ready, ready_rx) = tokio::sync::oneshot::channel();
    let subscription_task = tokio::spawn(async move {
        subscription
            .run_subscription(
                subscription_cancel,
                |_| async { Ok(()) },
                || {
                    let _ = ready.send(());
                },
            )
            .await
    });
    ready_rx.await.unwrap();
    for index in ["wrapped", "raw", ""] {
        let original = Arc::new(CredentialSnapshot {
            id: Arc::from(if index.is_empty() {
                "id"
            } else {
                "credential.json"
            }),
            provider: Arc::from(if index.is_empty() { "codex" } else { "claude" }),
            file_name: Arc::from(if index.is_empty() {
                ""
            } else {
                "credential.json"
            }),
            auth_index: Arc::from(index),
            attributes: BTreeMap::from([("api_key".into(), "key".into())]),
            proxy_connection_pool: Some(if index.is_empty() {
                ProxyConnectionPoolOverride::default()
            } else {
                ProxyConnectionPoolOverride {
                    enabled: Some(true),
                    max_idle_conns_per_host: Some(8),
                    ..Default::default()
                }
            }),
            metadata: BTreeMap::from([
                ("Token".into(), json!({"accessToken":" old-token "})),
                ("superseded".into(), json!(true)),
            ]),
            ..Default::default()
        });
        let updated = client.refresh_credential(original, &cancel).await.unwrap();
        assert_eq!(
            updated.metadata,
            BTreeMap::from([
                ("access_token".into(), json!("rotated-token")),
                ("unknown".into(), json!({"nested":true})),
            ])
        );
        assert_eq!(
            updated.auth_index.as_ref(),
            match index {
                "wrapped" => "returned-index",
                "raw" => "raw",
                _ => "f8283fa3c9ece54a",
            }
        );
        assert_eq!(
            updated.file_name.as_ref(),
            if index.is_empty() {
                ""
            } else {
                "credential.json"
            }
        );
        assert_eq!(
            updated.proxy_connection_pool,
            match index {
                "wrapped" => Some(ProxyConnectionPoolOverride {
                    enabled: Some(false),
                    idle_conn_timeout: " 5m ".into(),
                    max_idle_conns_per_host: Some(0),
                }),
                "raw" => Some(ProxyConnectionPoolOverride::default()),
                _ => None,
            }
        );
        assert_eq!((updated.generation, updated.credential_version), (7, 5));
        assert_eq!(updated.attributes["home"], "authoritative");
    }
    cancel.cancel();
    subscription_task.await.unwrap().unwrap();
    client.close();
    stop.cancel();
    peer.await.unwrap();
}
