use crate::{
    config::Config,
    runtime::{Result, redis_output::RedisOutput},
};
use axum::extract::connect_info::ConnectInfo;
use hyper::{Request, body::Incoming};
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::conn::auto::Builder,
};
use std::{
    collections::HashMap,
    convert::Infallible,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex, RwLock},
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, BufReader, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{Notify, mpsc},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const ACCEPT_QUEUE_CAPACITY: usize = 1024;
const HANDOFF_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn serve(
    listener: TcpListener,
    startup_config: Arc<Config>,
    config: Arc<RwLock<Arc<Config>>>,
    router: axum::Router,
    redis: Arc<RedisOutput>,
    stop: CancellationToken,
) -> Result<()> {
    let acceptor = build_acceptor(&startup_config)?;
    let (http_tx, mut http_rx) = mpsc::channel::<HttpConnection>(ACCEPT_QUEUE_CAPACITY);
    let closing = CancellationToken::new();
    let mut connections = JoinSet::new();
    let mut sockets = HashMap::new();
    let mut retry = Duration::from_millis(5);
    let mut retry_at = None;
    let mut fatal = None;
    loop {
        let next_accept = retry_at.unwrap_or_else(tokio::time::Instant::now);
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = tokio::time::sleep_until(next_accept), if retry_at.is_some() => retry_at = None,
            accepted = listener.accept(), if retry_at.is_none() => match accepted {
                Ok((stream, address)) => {
                    retry = Duration::from_millis(5);
                    let _ = stream.set_nodelay(true);
                    let state = Arc::new(SocketState {
                        socket: Mutex::new(SocketIo { stream: Some(stream), read: None, write: None }),
                        dropped: Notify::new(),
                    });
                    let stream = TrackedStream(state.clone());
                    let finished = state.clone();
                    let http_tx = http_tx.clone();
                    let redis = redis.clone();
                    let acceptor = acceptor.clone();
                    let closing = closing.clone();
                    let handle = connections.spawn(async move {
                        route(stream, address, redis, acceptor, http_tx, closing).await;
                        finished.dropped.notified().await;
                    });
                    sockets.insert(handle.id(), state);
                }
                Err(error) if transient_accept(&error) => {
                    retry_at = Some(tokio::time::Instant::now() + retry);
                    retry = (retry * 2).min(Duration::from_secs(1));
                }
                Err(error) => {
                    fatal = Some(error);
                    break;
                }
            },
            Some(connection) = http_rx.recv() => {
                let router = router.clone();
                let closing = closing.clone();
                connections.spawn(serve_http(connection, router, closing));
            }
            Some(result) = connections.join_next_with_id(), if !connections.is_empty() => {
                let id = match result {
                    Ok((id, ())) => id,
                    Err(error) => {
                        tracing::debug!(%error, "connection task ended");
                        error.id()
                    }
                };
                sockets.remove(&id);
            }
        }
    }
    drop(listener);
    drop(http_rx);
    drop(http_tx);
    closing.cancel();
    let timeout = config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get("shutdown-timeout")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    if timeout == 0
        || tokio::time::timeout(Duration::from_secs(timeout), async {
            while connections.join_next().await.is_some() {}
        })
        .await
        .is_err()
    {
        for state in sockets.values() {
            state.close();
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
    fatal.map_or(Ok(()), |error| Err(error.into()))
}

struct SocketIo {
    stream: Option<TcpStream>,
    read: Option<Waker>,
    write: Option<Waker>,
}
struct SocketState {
    socket: Mutex<SocketIo>,
    dropped: Notify,
}
impl SocketState {
    fn close(&self) {
        let mut socket = self.socket.lock().unwrap_or_else(|e| e.into_inner());
        socket.stream.take();
        if let Some(waker) = socket.read.take() {
            waker.wake();
        }
        if let Some(waker) = socket.write.take() {
            waker.wake();
        }
    }
}
struct TrackedStream(Arc<SocketState>);
impl Drop for TrackedStream {
    fn drop(&mut self) {
        self.0.close();
        self.0.dropped.notify_one();
    }
}
impl AsyncRead for TrackedStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut socket = self.0.socket.lock().unwrap_or_else(|e| e.into_inner());
        let Some(stream) = socket.stream.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let result = Pin::new(stream).poll_read(cx, buf);
        if result.is_pending() {
            socket.read = Some(cx.waker().clone());
        }
        result
    }
}
impl AsyncWrite for TrackedStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut socket = self.0.socket.lock().unwrap_or_else(|e| e.into_inner());
        let Some(stream) = socket.stream.as_mut() else {
            return Poll::Ready(Err(io::Error::from(io::ErrorKind::ConnectionAborted)));
        };
        let result = Pin::new(stream).poll_write(cx, buf);
        if result.is_pending() {
            socket.write = Some(cx.waker().clone());
        }
        result
    }
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let mut socket = self.0.socket.lock().unwrap_or_else(|e| e.into_inner());
        let Some(stream) = socket.stream.as_mut() else {
            return Poll::Ready(Err(io::Error::from(io::ErrorKind::ConnectionAborted)));
        };
        let result = Pin::new(stream).poll_write_vectored(cx, bufs);
        if result.is_pending() {
            socket.write = Some(cx.waker().clone());
        }
        result
    }
    fn is_write_vectored(&self) -> bool {
        true
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut socket = self.0.socket.lock().unwrap_or_else(|e| e.into_inner());
        match socket.stream.as_mut() {
            Some(stream) => Pin::new(stream).poll_flush(cx),
            None => Poll::Ready(Err(io::Error::from(io::ErrorKind::ConnectionAborted))),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut socket = self.0.socket.lock().unwrap_or_else(|e| e.into_inner());
        match socket.stream.as_mut() {
            Some(stream) => Pin::new(stream).poll_shutdown(cx),
            None => Poll::Ready(Ok(())),
        }
    }
}

enum ClientIo {
    Plain(TrackedStream),
    Tls(tokio_btls::SslStream<TrackedStream>),
}
impl AsyncRead for ClientIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}
impl AsyncWrite for ClientIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => Pin::new(stream).poll_write(cx, buf),
        }
    }
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::Tls(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
        }
    }
    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Plain(stream) => stream.is_write_vectored(),
            Self::Tls(stream) => stream.is_write_vectored(),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}
struct HttpConnection {
    stream: BufReader<ClientIo>,
    address: SocketAddr,
    http2: Option<bool>,
}

fn build_acceptor(config: &Config) -> Result<Option<btls::ssl::SslAcceptor>> {
    let enabled = config
        .get("tls.enable")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    if !enabled {
        return Ok(None);
    }
    let cert = config
        .get("tls.cert")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .trim();
    let key = config
        .get("tls.key")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .trim();
    if cert.is_empty() || key.is_empty() {
        return Err(crate::runtime::RuntimeError::Invalid(
            "tls.cert and tls.key are required when TLS is enabled".into(),
        ));
    }
    let mut builder = btls::ssl::SslAcceptor::mozilla_intermediate_v5(btls::ssl::SslMethod::tls())
        .map_err(|error| {
            crate::runtime::RuntimeError::Invalid(format!("TLS setup failed: {error}"))
        })?;
    builder.set_certificate_chain_file(cert).map_err(|error| {
        crate::runtime::RuntimeError::Invalid(format!("TLS certificate failed: {error}"))
    })?;
    builder
        .set_private_key_file(key, btls::ssl::SslFiletype::PEM)
        .map_err(|error| {
            crate::runtime::RuntimeError::Invalid(format!("TLS private key failed: {error}"))
        })?;
    builder.check_private_key().map_err(|error| {
        crate::runtime::RuntimeError::Invalid(format!(
            "TLS private key does not match certificate: {error}"
        ))
    })?;
    builder.set_alpn_select_callback(|_, client| {
        btls::ssl::select_next_proto(b"\x02h2\x08http/1.1", client)
            .ok_or(btls::ssl::AlpnError::NOACK)
    });
    Ok(Some(builder.build()))
}

fn transient_accept(error: &io::Error) -> bool {
    use io::ErrorKind;
    if matches!(
        error.kind(),
        ErrorKind::Interrupted
            | ErrorKind::WouldBlock
            | ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionReset
            | ErrorKind::TimedOut
            | ErrorKind::OutOfMemory
    ) {
        return true;
    }
    #[cfg(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd"
    ))]
    if matches!(error.raw_os_error(), Some(23 | 24 | 55 | 105)) {
        return true;
    }
    #[cfg(target_os = "windows")]
    if matches!(error.raw_os_error(), Some(10024 | 10055)) {
        return true;
    }
    false
}

async fn route(
    stream: TrackedStream,
    address: SocketAddr,
    redis: Arc<RedisOutput>,
    acceptor: Option<btls::ssl::SslAcceptor>,
    http_tx: mpsc::Sender<HttpConnection>,
    closing: CancellationToken,
) {
    let deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;
    let (stream, http2) = if let Some(acceptor) = acceptor {
        let Ok(ssl) = btls::ssl::Ssl::new(acceptor.context()) else {
            return;
        };
        let Ok(mut tls) = tokio_btls::SslStream::new(ssl, stream) else {
            return;
        };
        let accepted = tokio::select! {
            _ = closing.cancelled() => return,
            result = tokio::time::timeout_at(deadline, Pin::new(&mut tls).accept()) => matches!(result, Ok(Ok(()))),
        };
        if !accepted {
            return;
        }
        let mode = match tls.ssl().selected_alpn_protocol() {
            Some(b"h2") => Some(true),
            Some(b"http/1.1") => Some(false),
            _ => None,
        };
        (ClientIo::Tls(tls), mode)
    } else {
        (ClientIo::Plain(stream), None)
    };
    let mut stream = BufReader::new(stream);
    if http2.is_none() {
        let prefix = tokio::select! {
            _ = closing.cancelled() => return,
            result = tokio::time::timeout_at(deadline, stream.fill_buf()) => match result {
                Ok(Ok(bytes)) if !bytes.is_empty() => bytes[0],
                _ => return,
            }
        };
        if matches!(prefix, b'*' | b'$' | b'+' | b'-' | b':') {
            tokio::select! {
                _ = closing.cancelled() => {},
                _ = redis.handle(stream, address) => {},
            }
            return;
        }
    }
    let connection = HttpConnection {
        stream,
        address,
        http2,
    };
    tokio::select! {
        _ = closing.cancelled() => {},
        _ = tokio::time::timeout(HANDOFF_TIMEOUT, http_tx.send(connection)) => {},
    }
}

async fn serve_http(connection: HttpConnection, router: axum::Router, closing: CancellationToken) {
    let HttpConnection {
        stream,
        address,
        http2,
    } = connection;
    let service = tower::service_fn(move |mut request: Request<Incoming>| {
        let router = router.clone();
        async move {
            request.extensions_mut().insert(ConnectInfo(address));
            router
                .oneshot(request)
                .await
                .map_err(|never: Infallible| match never {})
        }
    });
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT);
    let builder = match http2 {
        Some(true) => builder.http2_only(),
        Some(false) => builder.http1_only(),
        None => builder,
    };
    let service = hyper_util::service::TowerToHyperService::new(service);
    let connection = builder.serve_connection_with_upgrades(TokioIo::new(stream), service);
    tokio::pin!(connection);
    tokio::select! {
        _ = closing.cancelled() => connection.as_mut().graceful_shutdown(),
        _ = &mut connection => return,
    }
    let _ = connection.await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        http::legacy::{ManagementAuth, ManagementAuthConfig},
        runtime::usage_output::UsageOutput,
    };
    use tokio::io::AsyncWriteExt;

    fn output() -> Arc<RedisOutput> {
        Arc::new(RedisOutput::new(
            Arc::new(RwLock::new(Arc::new(Config::parse_yaml(b"{}").unwrap()))),
            ManagementAuth::new(ManagementAuthConfig::default()),
            UsageOutput::default(),
        ))
    }

    async fn pair() -> (TcpStream, TrackedStream, Arc<SocketState>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let state = Arc::new(SocketState {
            socket: Mutex::new(SocketIo {
                stream: Some(stream),
                read: None,
                write: None,
            }),
            dropped: Notify::new(),
        });
        (peer, TrackedStream(state.clone()), state)
    }

    #[tokio::test]
    async fn acceptor_uses_startup_snapshot_before_first_poll() {
        let startup = Arc::new(Config::parse_yaml(b"tls:\n  enable: false\n").unwrap());
        let config = Arc::new(RwLock::new(startup.clone()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stop = CancellationToken::new();
        let server = serve(
            listener,
            startup,
            config.clone(),
            axum::Router::new(),
            output(),
            stop.clone(),
        );
        *config.write().unwrap() = Arc::new(Config::parse_yaml(b"tls:\n  enable: true\n").unwrap());
        stop.cancel();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn vectored_response_preserves_header_and_body_bytes() {
        use tokio::io::AsyncReadExt;

        let (mut peer, stream, _) = pair().await;
        let mut stream = ClientIo::Plain(stream);
        let header = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n";
        let mut slices = [io::IoSlice::new(header), io::IoSlice::new(b"hello")];
        let mut remaining = slices.as_mut_slice();
        while !remaining.is_empty() {
            let written = stream.write_vectored(remaining).await.unwrap();
            assert!(written > 0);
            io::IoSlice::advance_slices(&mut remaining, written);
        }
        let mut received = vec![0; header.len() + 5];
        peer.read_exact(&mut received).await.unwrap();
        assert_eq!(&received[..header.len()], header);
        assert_eq!(&received[header.len()..], b"hello");
    }

    #[tokio::test]
    async fn full_http_handoff_queue_expires_after_ten_seconds() {
        let (mut first_peer, first, _) = pair().await;
        let (mut second_peer, second, state) = pair().await;
        first_peer.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
        second_peer.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
        let (sender, mut receiver) = mpsc::channel(1);
        let address = "127.0.0.1:1".parse().unwrap();
        std::future::poll_fn(|cx| {
            state
                .socket
                .lock()
                .unwrap()
                .stream
                .as_ref()
                .unwrap()
                .poll_read_ready(cx)
        })
        .await
        .unwrap();
        route(
            first,
            address,
            output(),
            None,
            sender.clone(),
            CancellationToken::new(),
        )
        .await;
        let mut pending = Box::pin(route(
            second,
            address,
            output(),
            None,
            sender,
            CancellationToken::new(),
        ));
        assert!(futures_util::poll!(pending.as_mut()).is_pending());
        tokio::time::pause();
        let before = tokio::time::Instant::now();
        tokio::time::advance(Duration::from_secs(9)).await;
        assert!(futures_util::poll!(pending.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        pending.await;
        let elapsed = tokio::time::Instant::now() - before;
        assert!(
            elapsed >= HANDOFF_TIMEOUT && elapsed <= HANDOFF_TIMEOUT + Duration::from_millis(1)
        );
        assert!(state.socket.lock().unwrap().stream.is_none());
        assert_eq!(receiver.recv().await.unwrap().address, address);
    }

    #[tokio::test]
    async fn tls_handshake_and_sniff_share_one_deadline() {
        let (peer, stream, state) = pair().await;
        let root = env!("CARGO_MANIFEST_DIR");
        let yaml = format!(
            "tls:\n  enable: true\n  cert: {root}/tests/fixtures/server-cert.pem\n  key: {root}/tests/fixtures/server-key.pem\n"
        );
        let acceptor = build_acceptor(&Config::parse_yaml(yaml.as_bytes()).unwrap()).unwrap();
        let (sender, _receiver) = mpsc::channel(1);
        let mut pending = Box::pin(route(
            stream,
            "127.0.0.1:1".parse().unwrap(),
            output(),
            acceptor,
            sender,
            CancellationToken::new(),
        ));
        assert!(futures_util::poll!(pending.as_mut()).is_pending());
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(9)).await;
        tokio::time::resume();
        let task = tokio::spawn(pending);
        let mut connector = btls::ssl::SslConnector::builder(btls::ssl::SslMethod::tls()).unwrap();
        connector.set_verify(btls::ssl::SslVerifyMode::NONE);
        let ssl = connector
            .build()
            .configure()
            .unwrap()
            .into_ssl("localhost")
            .unwrap();
        let mut tls = tokio_btls::SslStream::new(ssl, peer).unwrap();
        Pin::new(&mut tls).connect().await.unwrap();
        tokio::time::pause();
        let before = tokio::time::Instant::now();
        tokio::time::advance(Duration::from_secs(1)).await;
        task.await.unwrap();
        assert!(tokio::time::Instant::now() - before < Duration::from_secs(2));
        assert!(state.socket.lock().unwrap().stream.is_none());
    }

    #[test]
    fn source_temporary_accept_errors_are_retryable() {
        for kind in [
            io::ErrorKind::Interrupted,
            io::ErrorKind::WouldBlock,
            io::ErrorKind::ConnectionAborted,
        ] {
            assert!(transient_accept(&io::Error::from(kind)));
        }
        #[cfg(unix)]
        for code in [23, 24] {
            assert!(transient_accept(&io::Error::from_raw_os_error(code)));
        }
    }
}
