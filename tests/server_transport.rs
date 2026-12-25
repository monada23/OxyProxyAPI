use bytes::Bytes;
use oxyproxy_api::{
    config::Config,
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    runtime::{redis_output::RedisOutput, server, usage_output::UsageOutput},
};
use std::{
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_util::sync::CancellationToken;
#[tokio::test]
async fn loopback_http_serves_and_shutdowns_on_cancel() {
    let config = Arc::new(RwLock::new(Arc::new(
        Config::parse_yaml(b"port: 0\n").unwrap(),
    )));
    let redis = Arc::new(RedisOutput::new(
        config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let startup = config.read().unwrap().clone();
    let task = tokio::spawn(server::serve(
        listener,
        startup,
        config,
        axum::Router::new().route("/", axum::routing::get(|| async { "ok" })),
        redis,
        stop.clone(),
    ));
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    assert!(response.windows(2).any(|window| window == b"ok"));
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn usage_queue_pop_and_subscription_share_output_state() {
    let output = UsageOutput::default();
    let (mut subscriber, unsubscribe) =
        output.subscribe(Some(Bytes::from_static(br#"{"support_refresh":true}"#)));
    assert_eq!(
        subscriber.recv().await.unwrap(),
        Bytes::from_static(br#"{"support_refresh":true}"#)
    );
    output.publish(Bytes::from_static(b"usage"), Duration::from_secs(60));
    assert_eq!(
        subscriber.recv().await.unwrap(),
        Bytes::from_static(b"usage")
    );
    unsubscribe();
    output.publish(Bytes::from_static(b"queued"), Duration::from_secs(60));
    assert_eq!(
        output.pop_oldest(1, Duration::from_secs(60)),
        vec![Bytes::from_static(b"queued")]
    );
}
#[tokio::test]
async fn resp_auth_and_pop_share_management_and_usage_state() {
    let config = Arc::new(RwLock::new(Arc::new(
        Config::parse_yaml(b"redis-usage-queue-retention-seconds: 60\n").unwrap(),
    )));
    let auth = ManagementAuth::new(ManagementAuthConfig {
        available: true,
        secret_hash: Some(bcrypt::hash("pw", 4).unwrap().into()),
        ..Default::default()
    });
    let usage = UsageOutput::default();
    usage.publish(Bytes::from_static(b"usage-record"), Duration::from_secs(60));
    let redis = RedisOutput::new(config, auth, usage);
    redis.set_enabled(true);
    let redis = Arc::new(redis);
    let (mut client, server) = tokio::io::duplex(4096);
    let task = tokio::spawn(async move {
        redis
            .handle(server, "127.0.0.1:1234".parse().unwrap())
            .await
            .unwrap()
    });
    client
        .write_all(b"*2\r\n$4\r\nAUTH\r\n$2\r\npw\r\n*2\r\n$4\r\nLPOP\r\n$5\r\nusage\r\n")
        .await
        .unwrap();
    let mut response = [0u8; 31];
    client.read_exact(&mut response[..5]).await.unwrap();
    assert_eq!(&response[..5], b"+OK\r\n");
    client.read_exact(&mut response[..19]).await.unwrap();
    assert_eq!(&response[..19], b"$12\r\nusage-record\r\n");
    drop(client);
    task.await.unwrap();
}

async fn start_server(
    yaml: &str,
    router: axum::Router,
) -> (
    std::net::SocketAddr,
    Arc<RwLock<Arc<Config>>>,
    Arc<RedisOutput>,
    CancellationToken,
    tokio::task::JoinHandle<oxyproxy_api::runtime::Result<()>>,
) {
    let config = Arc::new(RwLock::new(Arc::new(
        Config::parse_yaml(yaml.as_bytes()).unwrap(),
    )));
    let auth = ManagementAuth::new(ManagementAuthConfig {
        available: true,
        env_secret: Some("pw".into()),
        ..Default::default()
    });
    let redis = Arc::new(RedisOutput::new(
        config.clone(),
        auth,
        UsageOutput::default(),
    ));
    redis.set_enabled(true);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let startup = config.read().unwrap().clone();
    let task = tokio::spawn(server::serve(
        listener,
        startup,
        config.clone(),
        router,
        redis.clone(),
        stop.clone(),
    ));
    (address, config, redis, stop, task)
}

async fn expect_bytes<S: tokio::io::AsyncRead + Unpin>(stream: &mut S, expected: &[u8]) {
    let mut actual = vec![0; expected.len()];
    tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut actual))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actual, expected);
}

fn message(channel: &str, payload: &[u8]) -> Vec<u8> {
    let mut bytes = format!(
        "*3\r\n$7\r\nmessage\r\n${}\r\n{channel}\r\n${}\r\n",
        channel.len(),
        payload.len()
    )
    .into_bytes();
    bytes.extend_from_slice(payload);
    bytes.extend_from_slice(b"\r\n");
    bytes
}

#[tokio::test]
async fn shared_listener_serves_http1_http2_and_resp_despite_idle_connections() {
    let (address, _, redis, stop, task) = start_server(
        "port: 0\n",
        axum::Router::new().route("/", axum::routing::get(|| async { "ok" })),
    )
    .await;
    let idle = TcpStream::connect(address).await.unwrap();
    for http2 in [false, true] {
        let builder = wreq::Client::builder().no_proxy();
        let client = if http2 {
            builder.http2_only()
        } else {
            builder.http1_only()
        }
        .build()
        .unwrap();
        let response = client
            .get(format!("http://{address}/"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.version(),
            if http2 {
                http::Version::HTTP_2
            } else {
                http::Version::HTTP_11
            }
        );
        assert_eq!(response.text().await.unwrap(), "ok");
    }
    redis.publish_usage(Bytes::from_static(b"one")).await;
    redis.publish_usage(Bytes::from_static(b"two")).await;
    redis.publish_usage(Bytes::from_static(b"three")).await;
    let mut client = TcpStream::connect(address).await.unwrap();
    client.write_all(b"*3\r\n+AUTH\r\n+default\r\n+pw\r\n*3\r\n+RPOP\r\n+ usage \r\n:2\r\n*2\r\n+LPOP\r\n+usage\r\n").await.unwrap();
    expect_bytes(
        &mut client,
        b"+OK\r\n*2\r\n$3\r\none\r\n$3\r\ntwo\r\n$5\r\nthree\r\n",
    )
    .await;
    drop(client);
    drop(idle);
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn shared_tls_listener_negotiates_http1_http2_and_sniffs_resp_without_alpn() {
    let root = env!("CARGO_MANIFEST_DIR");
    let yaml = format!(
        "tls:\n  enable: true\n  cert: {root}/tests/fixtures/server-cert.pem\n  key: {root}/tests/fixtures/server-key.pem\n"
    );
    let (address, _, _, stop, task) = start_server(
        &yaml,
        axum::Router::new().route("/", axum::routing::get(|| async { "tls" })),
    )
    .await;
    for http2 in [false, true] {
        let builder = wreq::Client::builder()
            .no_proxy()
            .tls_cert_verification(false);
        let client = if http2 {
            builder.http2_only()
        } else {
            builder.http1_only()
        }
        .build()
        .unwrap();
        let response = client
            .get(format!("https://{address}/"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.version(),
            if http2 {
                http::Version::HTTP_2
            } else {
                http::Version::HTTP_11
            }
        );
        assert_eq!(response.text().await.unwrap(), "tls");
    }
    let mut connector = btls::ssl::SslConnector::builder(btls::ssl::SslMethod::tls()).unwrap();
    connector.set_verify(btls::ssl::SslVerifyMode::NONE);
    let ssl = connector
        .build()
        .configure()
        .unwrap()
        .into_ssl("localhost")
        .unwrap();
    let stream = TcpStream::connect(address).await.unwrap();
    let mut tls = tokio_btls::SslStream::new(ssl, stream).unwrap();
    std::pin::Pin::new(&mut tls).connect().await.unwrap();
    assert_eq!(tls.ssl().selected_alpn_protocol(), None);
    tls.write_all(b"*2\r\n+AUTH\r\n+pw\r\n*2\r\n+RPOP\r\n+usage\r\n")
        .await
        .unwrap();
    expect_bytes(&mut tls, b"+OK\r\n$-1\r\n").await;
    drop(tls);
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn subscriptions_keep_partial_command_frames_across_publications_and_release_queues() {
    let (address, _, redis, stop, task) = start_server("port: 0\n", axum::Router::new()).await;
    let mut client = TcpStream::connect(address).await.unwrap();
    client
        .write_all(b"*2\r\n+AUTH\r\n+pw\r\n*2\r\n+SUBSCRIBE\r\n+ usage \r\n")
        .await
        .unwrap();
    expect_bytes(
        &mut client,
        b"+OK\r\n*3\r\n$9\r\nsubscribe\r\n$5\r\nusage\r\n:1\r\n",
    )
    .await;
    expect_bytes(
        &mut client,
        &message("usage", br#"{"support_refresh":true}"#),
    )
    .await;
    client.write_all(b"*2\r\n+PING\r\n$4\r\npo").await.unwrap();
    redis
        .publish_usage(Bytes::from_static(b"during-frame"))
        .await;
    expect_bytes(&mut client, &message("usage", b"during-frame")).await;
    client.write_all(b"ng\r\n").await.unwrap();
    expect_bytes(&mut client, b"*2\r\n$4\r\npong\r\n$4\r\npong\r\n").await;
    redis.notify_usage_refresh();
    expect_bytes(&mut client, &message("usage", br#"{"refresh":true}"#)).await;
    client.write_all(b"*1\r\n+UNSUBSCRIBE\r\n").await.unwrap();
    expect_bytes(
        &mut client,
        b"*3\r\n$11\r\nunsubscribe\r\n$5\r\nusage\r\n:0\r\n",
    )
    .await;
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    redis
        .publish_usage(Bytes::from_static(b"queued-again"))
        .await;
    assert_eq!(
        redis.pop_oldest(1).await,
        [Bytes::from_static(b"queued-again")]
    );
    let mut errors = TcpStream::connect(address).await.unwrap();
    errors
        .write_all(b"*2\r\n+AUTH\r\n+pw\r\n*2\r\n+SUBSCRIBE\r\n+errors\r\n")
        .await
        .unwrap();
    expect_bytes(
        &mut errors,
        b"+OK\r\n*3\r\n$9\r\nsubscribe\r\n$6\r\nerrors\r\n:1\r\n",
    )
    .await;
    redis.publish_error(Bytes::from_static(b"error-record"));
    expect_bytes(&mut errors, &message("errors", b"error-record")).await;
    errors.write_all(b"*1\r\n+QUIT\r\n").await.unwrap();
    expect_bytes(&mut errors, b"+OK\r\n").await;
    assert_eq!(errors.read(&mut [0]).await.unwrap(), 0);
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn shutdown_uses_current_config_and_drains_active_http_requests() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let router = axum::Router::new().route(
        "/",
        axum::routing::get({
            let entered = entered.clone();
            let release = release.clone();
            move || {
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    entered.notify_one();
                    release.notified().await;
                    "drained"
                }
            }
        }),
    );
    let (address, config, _, stop, task) = start_server("shutdown-timeout: 0\n", router).await;
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    entered.notified().await;
    *config.write().unwrap() = Arc::new(Config::parse_yaml(b"shutdown-timeout: 1\n").unwrap());
    stop.cancel();
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    release.notify_one();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    assert!(response.ends_with(b"drained"));
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn immediate_shutdown_force_closes_an_owned_websocket_upgrade() {
    use axum::extract::ws::WebSocketUpgrade;
    let upgraded = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let router = axum::Router::new().route(
        "/",
        axum::routing::get({
            let upgraded = upgraded.clone();
            let release = release.clone();
            move |ws: WebSocketUpgrade| {
                let upgraded = upgraded.clone();
                let release = release.clone();
                async move {
                    ws.on_upgrade(move |socket| async move {
                        upgraded.notify_one();
                        release.notified().await;
                        drop(socket);
                    })
                }
            }
        }),
    );
    let (address, config, _, stop, task) = start_server("shutdown-timeout: 30\n", router).await;
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n").await.unwrap();
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        headers.push(stream.read_u8().await.unwrap());
    }
    assert!(headers.starts_with(b"HTTP/1.1 101"));
    upgraded.notified().await;
    *config.write().unwrap() = Arc::new(Config::parse_yaml(b"shutdown-timeout: 0\n").unwrap());
    stop.cancel();
    task.await.unwrap().unwrap();
    assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    release.notify_one();
}

#[tokio::test]
async fn authenticated_resp_has_no_remaining_initial_auth_deadline() {
    let config = Arc::new(RwLock::new(Arc::new(Config::parse_yaml(b"{}").unwrap())));
    let redis = RedisOutput::new(
        config,
        ManagementAuth::new(ManagementAuthConfig {
            available: true,
            env_secret: Some("pw".into()),
            ..Default::default()
        }),
        UsageOutput::default(),
    );
    redis.set_enabled(true);
    let (mut client, server) = tokio::io::duplex(4096);
    let task = tokio::spawn(async move {
        redis
            .handle(server, "127.0.0.1:1".parse().unwrap())
            .await
            .unwrap();
    });
    client.write_all(b"*2\r\n+AUTH\r\n+pw\r\n").await.unwrap();
    expect_bytes(&mut client, b"+OK\r\n").await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    client
        .write_all(b"*2\r\n+LPOP\r\n+usage\r\n")
        .await
        .unwrap();
    expect_bytes(&mut client, b"$-1\r\n").await;
    drop(client);
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn usage_retention_defaults_caps_and_reads_the_current_config() {
    let config = Arc::new(RwLock::new(Arc::new(
        Config::parse_yaml(b"redis-usage-queue-retention-seconds: -1\n").unwrap(),
    )));
    let redis = RedisOutput::new(
        config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    );
    redis.set_enabled(true);
    redis
        .publish_usage(Bytes::from_static(b"default-boundary"))
        .await;
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(
        redis.pop_oldest(1).await,
        [Bytes::from_static(b"default-boundary")]
    );
    redis.publish_usage(Bytes::from_static(b"old")).await;
    tokio::time::advance(Duration::from_secs(61)).await;
    assert!(redis.pop_oldest(1).await.is_empty());
    *config.write().unwrap() =
        Arc::new(Config::parse_yaml(b"redis-usage-queue-retention-seconds: 7200\n").unwrap());
    redis
        .publish_usage(Bytes::from_static(b"cap-boundary"))
        .await;
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert_eq!(
        redis.pop_oldest(1).await,
        [Bytes::from_static(b"cap-boundary")]
    );
    redis
        .publish_usage(Bytes::from_static(b"cap-expired"))
        .await;
    tokio::time::advance(Duration::from_secs(3601)).await;
    assert!(redis.pop_oldest(1).await.is_empty());
}

#[tokio::test]
async fn home_resp_returns_the_source_error_and_closes() {
    let (address, _, _, stop, task) =
        start_server("home:\n  enabled: true\n", axum::Router::new()).await;
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(b"*2\r\n+AUTH\r\n+pw\r\n").await.unwrap();
    expect_bytes(
        &mut stream,
        b"-ERR redis usage output disabled in home mode\r\n",
    )
    .await;
    assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn current_shutdown_timeout_force_closes_an_unfinished_request() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let router = axum::Router::new().route(
        "/",
        axum::routing::get({
            let entered = entered.clone();
            move || {
                let entered = entered.clone();
                async move {
                    entered.notify_one();
                    std::future::pending::<&'static str>().await
                }
            }
        }),
    );
    let (address, config, _, stop, task) = start_server("shutdown-timeout: 30\n", router).await;
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    entered.notified().await;
    *config.write().unwrap() = Arc::new(Config::parse_yaml(b"shutdown-timeout: 1\n").unwrap());
    tokio::time::pause();
    stop.cancel();
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    tokio::time::advance(Duration::from_secs(1)).await;
    task.await.unwrap().unwrap();
    assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
}
