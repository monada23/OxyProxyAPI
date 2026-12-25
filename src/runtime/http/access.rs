use crate::{
    config::Config,
    http::common::{TrustedProxies, resolve_client_ip},
    logging::{AccessLog, RequestId, RequestLogState, format_access_log, is_ai_api_path},
};
use axum::{
    Router,
    body::Body,
    extract::{ConnectInfo, State},
    middleware::{self, Next},
    response::Response,
};
use http::Request;
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use std::{
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, RwLock},
    task::{Context, Poll},
    time::Instant,
};

pub(super) fn apply(router: Router, config: &Arc<RwLock<Arc<Config>>>) -> Router {
    let proxies = TrustedProxies::from_config(
        &config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .value,
    );
    router.layer(middleware::from_fn_with_state(proxies, log_request))
}

async fn log_request(
    State(proxies): State<TrustedProxies>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    let request_id = is_ai_api_path(request.uri().path()).then(uuid::Uuid::now_v7);
    if let Some(id) = request_id {
        request.extensions_mut().insert(RequestId(id));
    }
    let http_log = Arc::new(RequestLogState::new(request_id));
    request.extensions_mut().insert(http_log.clone());
    let peer = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|peer| peer.0.ip());
    let mut completion = Completion {
        start: Instant::now(),
        url: request.uri().to_string(),
        method: request.method().to_string(),
        client_ip: resolve_client_ip(peer, request.headers(), &proxies.0)
            .map(|ip| ip.into_owned())
            .unwrap_or_default(),
        request_id: request_id.map(|id| id.to_string()).unwrap_or_default(),
        status: 200,
        http_log: http_log.clone(),
    };
    let mut response = next.run(request).await;
    if let Ok(trace) = http::HeaderValue::from_str(&http_log.trace_id())
        && !trace.is_empty()
    {
        response.headers_mut().insert("x-cpa-trace-id", trace);
    }
    completion.status = response.status().as_u16();
    let (parts, body) = response.into_parts();
    if body.is_end_stream() {
        drop(completion);
        Response::from_parts(parts, body)
    } else {
        Response::from_parts(
            parts,
            Body::new(LoggedBody {
                body,
                completion: Some(completion),
            }),
        )
    }
}

struct Completion {
    start: Instant,
    url: String,
    method: String,
    client_ip: String,
    request_id: String,
    status: u16,
    http_log: Arc<RequestLogState>,
}

impl Drop for Completion {
    fn drop(&mut self) {
        if let Some(line) = format_access_log(&AccessLog {
            url: &self.url,
            method: &self.method,
            status: self.status,
            elapsed: self.start.elapsed(),
            client_ip: &self.client_ip,
            credits_used: self.http_log.credits_used(),
            private_errors: "",
            skip: false,
        }) {
            match line.level {
                "error" => tracing::error!(request_id = %self.request_id, "{}", line.message),
                "warning" => tracing::warn!(request_id = %self.request_id, "{}", line.message),
                _ => tracing::info!(request_id = %self.request_id, "{}", line.message),
            }
        }
    }
}

struct LoggedBody {
    body: Body,
    completion: Option<Completion>,
}

impl HttpBody for LoggedBody {
    type Data = bytes::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let result = Pin::new(&mut self.body).poll_frame(cx);
        if matches!(result, Poll::Ready(None | Some(Err(_)))) || self.body.is_end_stream() {
            self.completion.take();
        }
        result
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logging::{AppLogger, HomeAppForwarder, LogReader, tracing::AppTracing};
    use axum::{body::to_bytes, extract::Extension, routing::get};
    use bytes::Bytes;
    use http::{StatusCode, header};
    use std::sync::Mutex;
    use tower::ServiceExt;
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    #[tokio::test]
    async fn actual_http_logs_follow_body_completion_client_identity_and_file_reload() {
        let directory = tempfile::tempdir().unwrap();
        let config = Arc::new(RwLock::new(Arc::new(
            Config::parse_yaml(b"max-request-body-bytes: 4\ntrusted-proxies: []\n").unwrap(),
        )));
        let home = HomeAppForwarder::start(1);
        let logger =
            Arc::new(AppLogger::new(directory.path().into(), true, 0, home.clone()).unwrap());
        let tracing = AppTracing::default();
        assert!(tracing.bind(logger.clone(), config.clone()));
        let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(tracing));
        async {
            let (send, receive) = tokio::sync::mpsc::channel::<Bytes>(2);
            let receive = Arc::new(Mutex::new(Some(receive)));
            let routes = Router::new()
                .route("/healthz", get(|| async { "ok" }))
                .route(
                    "/v1/models",
                    get(|Extension(id): Extension<RequestId>| async move { id.0.to_string() }),
                )
                .route(
                    "/v1/stream",
                    get(move || {
                        let receive = receive.lock().unwrap().take().unwrap();
                        async move {
                            Body::from_stream(futures_util::stream::unfold(
                                receive,
                                |mut receive| async move {
                                    receive
                                        .recv()
                                        .await
                                        .map(|chunk| (Ok::<_, std::io::Error>(chunk), receive))
                                },
                            ))
                        }
                    }),
                );
            let routes = super::super::finish_router(routes, config.clone(), false);
            let health = routes
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/healthz")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(to_bytes(health.into_body(), 1024).await.unwrap(), "ok");
            let response = routes
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/v1/stream")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                std::fs::read(directory.path().join("main.log")).unwrap(),
                b""
            );
            send.send(Bytes::from_static(b"one")).await.unwrap();
            send.send(Bytes::from_static(b"two")).await.unwrap();
            drop(send);
            assert_eq!(
                to_bytes(response.into_body(), 1024).await.unwrap(),
                "onetwo"
            );
            let mut request = Request::builder()
                .uri("/v1/models?key=abcdefghijklmnop")
                .header("x-forwarded-for", "192.0.2.10")
                .body(Body::empty())
                .unwrap();
            request
                .extensions_mut()
                .insert(ConnectInfo("127.0.0.1:1234".parse::<SocketAddr>().unwrap()));
            let response = routes.clone().oneshot(request).await.unwrap();
            let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
            let id = uuid::Uuid::parse_str(std::str::from_utf8(&bytes).unwrap()).unwrap();
            assert_eq!(id.get_version_num(), 7);
            let response = routes
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/models")
                        .header(header::CONTENT_LENGTH, "5")
                        .body(Body::from("12345"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
            to_bytes(response.into_body(), 1024).await.unwrap();
            let lines = LogReader::new(directory.path().into(), false, true)
                .read("", "100", "")
                .unwrap()
                .lines;
            assert_eq!(lines.len(), 3);
            assert!(lines[0].contains("/v1/stream") && lines[0].contains("200 |"));
            assert!(lines[1].contains(&id.to_string()[28..]) && lines[1].contains("127.0.0.1"));
            assert!(lines[1].contains("/v1/models?key=abcd...mnop"));
            assert!(lines[2].contains("413 |") && lines[2].contains("[warn "));
            logger.configure(directory.path().into(), false, 0).unwrap();
            let (hook, _guard) = logger.install_tui_hook();
            let response = routes
                .oneshot(
                    Request::builder()
                        .uri("/v1/models")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            to_bytes(response.into_body(), 1024).await.unwrap();
            assert_eq!(hook.drain().len(), 1);
            assert_eq!(
                LogReader::new(directory.path().into(), false, true)
                    .read("", "100", "")
                    .unwrap()
                    .lines,
                lines
            );
        }
        .with_subscriber(dispatch)
        .await;
        home.stop().await;
    }
}
