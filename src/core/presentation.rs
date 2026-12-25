use std::{
    collections::BTreeMap,
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::body::Body;
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, StatusCode};
use serde_json::Value;
use tokio::{
    sync::{mpsc, oneshot},
    time::{self, Instant},
};
use tokio_util::sync::CancellationToken;

use super::{
    ExecutionError, ExecutionResponse, execution::ForwardedBody, lifecycle::RequestLifecycle,
};
use crate::{logging::RequestCapture, plugin::CompletionOutcome};

pub struct ResponsePresentation {
    pub interval: Duration,
    pub before_first_token: bool,
    pub heartbeat: Bytes,
    pub headers: HeaderMap,
    pub error_response: fn(&ExecutionError) -> ExecutionResponse,
    pub error_frame: fn(&ExecutionError) -> Bytes,
}

struct Delivery {
    reply: Option<oneshot::Sender<Result<ExecutionResponse, ExecutionError>>>,
    sender: Option<mpsc::Sender<Result<Bytes, io::Error>>>,
    capture: Option<Arc<RequestCapture>>,
    cancel: CancellationToken,
    shutdown: CancellationToken,
    committed: Arc<AtomicBool>,
}

impl Delivery {
    fn commit(
        &mut self,
        status: StatusCode,
        headers: HeaderMap,
        incomplete: bool,
        metadata: BTreeMap<String, Value>,
    ) {
        self.committed.store(true, Ordering::SeqCst);
        if let Some(capture) = &self.capture {
            capture.response_metadata(status.as_u16(), &headers);
        }
        let (sender, receiver) = mpsc::channel(16);
        self.sender = Some(sender);
        let response = ExecutionResponse {
            status,
            headers,
            body: Body::from_stream(ForwardedBody {
                receiver,
                cancel: self.cancel.clone(),
                finished: false,
            }),
            incomplete,
            metadata,
        };
        if let Some(reply) = self.reply.take()
            && reply.send(Ok(response)).is_err()
        {
            self.cancel.cancel();
        }
    }

    // Keep empty writes: they carry explicit flushes through the HTTP body stream.
    async fn write(&mut self, bytes: Bytes) -> bool {
        if let Some(capture) = &self.capture
            && let Err(error) = capture.append_response_chunk(&bytes)
        {
            tracing::warn!(%error, "response log capture failed");
        }
        let sent = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => false,
            _ = self.shutdown.cancelled() => false,
            result = self.sender.as_ref().expect("committed response").send(Ok(bytes)) => result.is_ok(),
        };
        if !sent {
            self.cancel.cancel();
        }
        sent
    }
}

pub(crate) async fn relay(
    run: impl Future<Output = Result<ExecutionResponse, ExecutionError>> + Send,
    lifecycle: RequestLifecycle,
    capture: Option<Arc<RequestCapture>>,
    cancel: CancellationToken,
    shutdown: CancellationToken,
    reply: oneshot::Sender<Result<ExecutionResponse, ExecutionError>>,
    presentation: ResponsePresentation,
    committed: Arc<AtomicBool>,
    mut continuity_wait: tokio::sync::watch::Receiver<bool>,
) -> crate::runtime::Result<()> {
    let mut delivery = Delivery {
        reply: Some(reply),
        sender: None,
        capture,
        cancel: cancel.clone(),
        shutdown: shutdown.clone(),
        committed,
    };
    let ticks_enabled = !presentation.interval.is_zero();
    let heartbeat = time::sleep(presentation.interval);
    tokio::pin!(heartbeat);
    let wait_interval = if ticks_enabled {
        presentation.interval
    } else {
        Duration::from_secs(10)
    };
    let wait_heartbeat = time::sleep(wait_interval);
    tokio::pin!(wait_heartbeat);
    let mut wait_observer_open = true;
    tokio::pin!(run);
    let result = loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break run.as_mut().await,
            _ = shutdown.cancelled() => { cancel.cancel(); break run.as_mut().await; }
            result = &mut run => break result,
            changed = continuity_wait.changed(), if wait_observer_open => {
                if changed.is_err() {
                    wait_observer_open = false;
                } else if *continuity_wait.borrow_and_update() {
                    wait_heartbeat.as_mut().reset(Instant::now() + wait_interval);
                }
            }
            _ = &mut wait_heartbeat, if !presentation.before_first_token && *continuity_wait.borrow() => {
                if delivery.sender.is_none() {
                    delivery.commit(StatusCode::OK, presentation.headers.clone(), false, BTreeMap::new());
                }
                if !delivery.write(presentation.heartbeat.clone()).await || !delivery.write(Bytes::new()).await {
                    break run.as_mut().await;
                }
                wait_heartbeat.as_mut().reset(Instant::now() + wait_interval);
            }
            _ = &mut heartbeat, if ticks_enabled && presentation.before_first_token => {
                if delivery.sender.is_none() {
                    delivery.commit(StatusCode::OK, presentation.headers.clone(), false, BTreeMap::new());
                }
                if !delivery.write(presentation.heartbeat.clone()).await || !delivery.write(Bytes::new()).await {
                    break run.as_mut().await;
                }
                heartbeat.as_mut().reset(Instant::now() + presentation.interval);
            }
        }
    };
    let response = match result {
        Ok(response) => Some(response),
        Err(error) => {
            lifecycle
                .complete(
                    if cancel.is_cancelled() {
                        CompletionOutcome::Canceled
                    } else {
                        CompletionOutcome::Failed
                    },
                    error.status.as_u16(),
                    &error.message,
                )
                .await;
            if cancel.is_cancelled() {
                None
            } else if delivery.sender.is_some() {
                delivery.write((presentation.error_frame)(&error)).await;
                None
            } else {
                Some((presentation.error_response)(&error))
            }
        }
    };
    if let Some(response) = response {
        let mut pending = Some((
            response.status,
            response.headers,
            response.incomplete,
            response.metadata,
        ));
        let mut input = response.body.into_data_stream();
        let mut failed = false;
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = shutdown.cancelled() => { cancel.cancel(); break; }
                chunk = input.next() => {
                    let Some(chunk) = chunk else { break; };
                    if failed { continue; }
                    let bytes = match chunk {
                        Ok(bytes) => bytes,
                        Err(error) => {
                            failed = true;
                            let message = error.to_string();
                            let error = ExecutionError {
                                status: StatusCode::INTERNAL_SERVER_ERROR,
                                body: Bytes::from(message.clone()), message: message.into(),
                                headers: HeaderMap::new(), retry_after: None,
                                request_scoped: true, credential_scoped: false,
                                stream_truncated: true, transient_rate_limit: false, accepted: true,
                                replay: Default::default(),
                                home_request_retry: None,
                                home_scheduler_rejected: false,
                            };
                            (presentation.error_frame)(&error)
                        }
                    };
                    if bytes.is_empty() { continue; }
                    if delivery.sender.is_none() {
                        let (status, headers, incomplete, metadata) = pending.take().expect("pending response");
                        delivery.commit(status, headers, incomplete, metadata);
                    }
                    if !delivery.write(bytes).await { break; }
                    heartbeat.as_mut().reset(Instant::now() + presentation.interval);
                }
                _ = &mut heartbeat, if ticks_enabled && !failed && (presentation.before_first_token || delivery.sender.is_some()) => {
                    if delivery.sender.is_none() {
                        let (status, headers, incomplete, metadata) = pending.take().expect("pending response");
                        delivery.commit(status, headers, incomplete, metadata);
                    }
                    if !delivery.write(presentation.heartbeat.clone()).await || !delivery.write(Bytes::new()).await { break; }
                    heartbeat.as_mut().reset(Instant::now() + presentation.interval);
                }
            }
        }
        drop(input);
        if delivery.sender.is_none() && !cancel.is_cancelled() && !shutdown.is_cancelled() {
            let (status, headers, incomplete, metadata) = pending.take().expect("pending response");
            delivery.commit(status, headers, incomplete, metadata);
        }
    }
    lifecycle.finish_presentation().await;
    drop(delivery);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        logging::{Logger, LoggingConfig, RequestInfo},
        plugin::{RequestCompletion, RequestInterceptors},
    };
    use http_body_util::BodyExt;

    fn setup(directory: &std::path::Path) -> (RequestLifecycle, Arc<RequestCapture>) {
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: true,
            commercial_mode: false,
            error_logs_max_files: 10,
            logs_max_total_size_mb: 0,
            directory: directory.to_owned(),
            version: "test".into(),
        }));
        let capture = logger
            .begin(RequestInfo::new(
                "/responses".into(),
                "POST".into(),
                HeaderMap::new(),
                "presentation-test".into(),
            ))
            .unwrap()
            .unwrap();
        capture.request_body_complete();
        let now = chrono::Utc::now();
        let lifecycle = RequestLifecycle::new(
            RequestInterceptors::default(),
            RequestCompletion {
                request_id: "presentation-test".into(),
                trace_id: "trace".into(),
                source_format: "openai-response".into(),
                model: "model".into(),
                requested_model: "model".into(),
                stream: true,
                outcome: CompletionOutcome::Failed,
                status_code: 0,
                error: String::new(),
                started_at: now,
                completed_at: now,
                metadata: BTreeMap::new(),
            },
        )
        .with_logging(Some((logger, capture.clone())))
        .with_presentation(true);
        (lifecycle, capture)
    }

    fn upstream_error() -> ExecutionError {
        ExecutionError {
            status: StatusCode::BAD_GATEWAY,
            message: "upstream failed".into(),
            body: Bytes::from_static(b"{\"error\":\"upstream failed\"}"),
            headers: HeaderMap::new(),
            retry_after: None,
            request_scoped: true,
            credential_scoped: false,
            stream_truncated: false,
            transient_rate_limit: false,
            accepted: false,
            replay: Default::default(),
            home_request_retry: None,
            home_scheduler_rejected: false,
        }
    }
    fn error_response(error: &ExecutionError) -> ExecutionResponse {
        ExecutionResponse {
            status: error.status,
            headers: error.headers.clone(),
            body: Body::from(error.body.clone()),
            incomplete: false,
            metadata: BTreeMap::new(),
        }
    }
    fn error_frame(error: &ExecutionError) -> Bytes {
        Bytes::from(format!(
            "event: error\ndata: {}\n\n",
            String::from_utf8_lossy(&error.body)
        ))
    }
    fn options() -> ResponsePresentation {
        ResponsePresentation {
            interval: Duration::from_secs(1),
            before_first_token: true,
            heartbeat: Bytes::from_static(b": keep-alive\n\n"),
            headers: [(
                http::header::CONTENT_TYPE,
                http::HeaderValue::from_static("text/event-stream"),
            )]
            .into_iter()
            .collect(),
            error_response,
            error_frame,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn heartbeat_commits_before_upstream_headers_and_projects_later_error_once() {
        let directory = tempfile::tempdir().unwrap();
        let (lifecycle, capture) = setup(directory.path());
        let (started, starting) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let run = async move {
            started.send(()).unwrap();
            released.await.unwrap();
            Err(upstream_error())
        };
        let (reply, receive) = oneshot::channel();
        let task = tokio::spawn(relay(
            run,
            lifecycle,
            Some(capture.clone()),
            CancellationToken::new(),
            CancellationToken::new(),
            reply,
            options(),
            Arc::new(AtomicBool::new(false)),
            tokio::sync::watch::channel(false).1,
        ));
        starting.await.unwrap();
        time::advance(Duration::from_secs(1)).await;
        let response = receive.await.unwrap().unwrap();
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(
            response.headers[http::header::CONTENT_TYPE],
            "text/event-stream"
        );
        release.send(()).unwrap();
        let body = response.body.collect().await.unwrap().to_bytes();
        assert_eq!(
            body,
            b": keep-alive\n\nevent: error\ndata: {\"error\":\"upstream failed\"}\n\n".as_slice()
        );
        task.await.unwrap().unwrap();
        assert!(capture.is_closed());
        let file = std::fs::read_dir(directory.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let log = std::fs::read_to_string(file).unwrap();
        let response = log.split("=== RESPONSE ===").nth(1).unwrap();
        assert!(response.contains("Status: 200"));
        assert_eq!(response.matches(": keep-alive").count(), 1);
        assert_eq!(response.matches("event: error").count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_presented_body_waits_for_owned_settlement_before_log_finalization() {
        let directory = tempfile::tempdir().unwrap();
        let (lifecycle, capture) = setup(directory.path());
        let cancel = CancellationToken::new();
        let observed_cancel = cancel.clone();
        let (started, starting) = oneshot::channel();
        let (settling, settlement) = oneshot::channel();
        let (finish, finished) = oneshot::channel();
        let run = async move {
            started.send(()).unwrap();
            observed_cancel.cancelled().await;
            settling.send(()).unwrap();
            finished.await.unwrap();
            Err(upstream_error())
        };
        let (reply, receive) = oneshot::channel();
        let task = tokio::spawn(relay(
            run,
            lifecycle,
            Some(capture.clone()),
            cancel,
            CancellationToken::new(),
            reply,
            options(),
            Arc::new(AtomicBool::new(false)),
            tokio::sync::watch::channel(false).1,
        ));
        starting.await.unwrap();
        time::advance(Duration::from_secs(1)).await;
        let response = receive.await.unwrap().unwrap();
        drop(response);
        settlement.await.unwrap();
        assert_eq!(capture.is_closed(), false);
        finish.send(()).unwrap();
        task.await.unwrap().unwrap();
        assert!(capture.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn configured_bootstrap_timing_preserves_uncommitted_error_projection() {
        for (interval, before_first_token) in
            [(Duration::ZERO, true), (Duration::from_secs(1), false)]
        {
            let directory = tempfile::tempdir().unwrap();
            let (lifecycle, capture) = setup(directory.path());
            let (started, starting) = oneshot::channel();
            let (release, released) = oneshot::channel();
            let run = async move {
                started.send(()).unwrap();
                released.await.unwrap();
                Err(upstream_error())
            };
            let mut presentation = options();
            presentation.interval = interval;
            presentation.before_first_token = before_first_token;
            let (reply, receive) = oneshot::channel();
            let task = tokio::spawn(relay(
                run,
                lifecycle,
                Some(capture.clone()),
                CancellationToken::new(),
                CancellationToken::new(),
                reply,
                presentation,
                Arc::new(AtomicBool::new(false)),
                tokio::sync::watch::channel(false).1,
            ));
            starting.await.unwrap();
            time::advance(Duration::from_secs(10)).await;
            release.send(()).unwrap();
            let response = receive.await.unwrap().unwrap();
            assert_eq!(response.status, StatusCode::BAD_GATEWAY);
            assert_eq!(
                response.body.collect().await.unwrap().to_bytes(),
                upstream_error().body
            );
            task.await.unwrap().unwrap();
            assert!(capture.is_closed());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn post_first_token_heartbeat_starts_with_delivered_content() {
        let directory = tempfile::tempdir().unwrap();
        let (lifecycle, capture) = setup(directory.path());
        let completion = lifecycle.clone();
        let (started, starting) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let (finish, finished) = oneshot::channel();
        let run = async move {
            started.send(()).unwrap();
            released.await.unwrap();
            let body = futures_util::stream::once(async {
                Ok::<_, io::Error>(Bytes::from_static(b"first"))
            })
            .chain(futures_util::stream::once(async move {
                finished.await.unwrap();
                completion
                    .complete(CompletionOutcome::Succeeded, 200, "")
                    .await;
                Ok(Bytes::new())
            }));
            Ok(ExecutionResponse {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: Body::from_stream(body),
                incomplete: false,
                metadata: BTreeMap::new(),
            })
        };
        let mut presentation = options();
        presentation.before_first_token = false;
        let (reply, receive) = oneshot::channel();
        let task = tokio::spawn(relay(
            run,
            lifecycle,
            Some(capture.clone()),
            CancellationToken::new(),
            CancellationToken::new(),
            reply,
            presentation,
            Arc::new(AtomicBool::new(false)),
            tokio::sync::watch::channel(false).1,
        ));
        starting.await.unwrap();
        time::advance(Duration::from_secs(10)).await;
        release.send(()).unwrap();
        let mut response = receive.await.unwrap().unwrap();
        assert_eq!(
            response
                .body
                .frame()
                .await
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap(),
            "first"
        );
        time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            response
                .body
                .frame()
                .await
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap(),
            ": keep-alive\n\n"
        );
        finish.send(()).unwrap();
        response.body.collect().await.unwrap();
        task.await.unwrap().unwrap();
        assert!(capture.is_closed());
    }

    #[tokio::test]
    async fn execution_join_drains_work_spawned_by_an_owned_operation() {
        let tasks = Arc::new(crate::runtime::RuntimeTasks::default());
        let nested_tasks = tasks.clone();
        let (release, released) = oneshot::channel();
        let (started, starting) = oneshot::channel();
        let (finish, finished) = oneshot::channel();
        tasks.spawn(async move {
            released.await.unwrap();
            nested_tasks.spawn(async move {
                started.send(()).unwrap();
                finished.await.unwrap();
                Ok(())
            });
            Ok(())
        });
        let joining = tasks.join();
        tokio::pin!(joining);
        assert!(matches!(
            futures_util::poll!(&mut joining),
            std::task::Poll::Pending
        ));
        release.send(()).unwrap();
        tokio::select! {
            biased;
            _ = &mut joining => panic!("execution drain ended before nested work"),
            _ = starting => {}
        }
        finish.send(()).unwrap();
        joining.await.unwrap();
    }
}
