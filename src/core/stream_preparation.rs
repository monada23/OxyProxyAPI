use std::{error::Error, io, pin::Pin, sync::Arc};

use axum::body::Body;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, StatusCode, header};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use super::{ExecutionError, ExecutionResponse, RequestContext};
use crate::plugin::{AfterAuthCapture, RequestInterceptors, StreamInterception};

pub type StreamPreparationFuture =
    Pin<Box<dyn Future<Output = Result<ExecutionResponse, StreamPreparationFailure>> + Send>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamFailureOrigin {
    ExecutorInvocation,
    ExecutorChunk,
    PluginInvocation,
    ProtocolValidation,
    Presentation,
    Cancellation,
}

#[derive(Clone, Debug, thiserror::Error)]
#[error("{error}")]
pub struct StreamPreparationFailure {
    #[source]
    pub error: ExecutionError,
    pub origin: StreamFailureOrigin,
}

impl StreamPreparationFailure {
    pub fn new(error: ExecutionError, origin: StreamFailureOrigin) -> Self {
        Self { error, origin }
    }

    pub fn message(
        status: StatusCode,
        message: &str,
        headers: HeaderMap,
        origin: StreamFailureOrigin,
    ) -> Self {
        Self::new(
            ExecutionError {
                status,
                message: message.into(),
                body: Bytes::from(
                    crate::http::common::error_body(status, message, false).to_string(),
                ),
                headers,
                retry_after: None,
                request_scoped: true,
                credential_scoped: false,
                stream_truncated: false,
                transient_rate_limit: false,
                accepted: false,
                replay: Default::default(),
                home_request_retry: None,
                home_scheduler_rejected: false,
            },
            origin,
        )
    }

    pub fn from_body_error(mut source: &(dyn Error + 'static)) -> Option<Self> {
        loop {
            if let Some(failure) = source.downcast_ref::<Self>() {
                return Some(failure.clone());
            }
            if let Some(error) = source.downcast_ref::<ExecutionError>() {
                return Some(Self::new(error.clone(), StreamFailureOrigin::ExecutorChunk));
            }
            source = source
                .downcast_ref::<io::Error>()
                .and_then(io::Error::get_ref)
                .map(|error| error as &(dyn Error + 'static))
                .or_else(|| source.source())?;
        }
    }
}

/// Per-attempt stream snapshots, interception state, and pre-output readiness boundary.
pub(crate) struct StreamInterceptionOptions {
    pub chain: RequestInterceptors,
    pub context: Arc<RequestContext>,
    pub eager_header_init: bool,
    pub passthrough_headers: bool,
}

pub struct AttemptStreamPreparation {
    response: ExecutionResponse,
    capture: Option<AfterAuthCapture>,
    cancel: CancellationToken,
    base_headers: HeaderMap,
    protocol_headers: HeaderMap,
    interception: Option<Arc<Mutex<StreamInterception>>>,
    delivery_mapped: bool,
    eager_header_init: bool,
    passthrough_headers: bool,
}

impl AttemptStreamPreparation {
    pub(crate) fn new(
        mut response: ExecutionResponse,
        capture: Option<AfterAuthCapture>,
        cancel: CancellationToken,
        options: Option<StreamInterceptionOptions>,
    ) -> Self {
        let base_headers = response.headers.clone();
        let mut eager_header_init = false;
        let mut passthrough_headers = false;
        let interception = options.and_then(|options| {
            eager_header_init = options.eager_header_init;
            passthrough_headers = options.passthrough_headers;
            if !options.chain.has_stream_interceptor() {
                return None;
            }
            capture.as_ref().map(|capture| {
                Arc::new(Mutex::new(StreamInterception::new(
                    options.chain,
                    capture.clone(),
                    options.context,
                    base_headers.clone(),
                )))
            })
        });
        if let Some(state) = &interception {
            let input = std::mem::replace(&mut response.body, Body::empty());
            response.body =
                intercepted_body(input, state.clone(), cancel.clone(), base_headers.clone());
        }
        Self {
            response,
            capture,
            cancel,
            base_headers,
            protocol_headers: HeaderMap::new(),
            interception,
            delivery_mapped: false,
            eager_header_init,
            passthrough_headers,
        }
    }

    pub fn untracked(response: ExecutionResponse) -> Self {
        Self {
            base_headers: response.headers.clone(),
            response,
            capture: None,
            cancel: CancellationToken::new(),
            protocol_headers: HeaderMap::new(),
            interception: None,
            delivery_mapped: false,
            eager_header_init: false,
            passthrough_headers: true,
        }
    }

    pub fn after_auth_capture(&self) -> Option<&AfterAuthCapture> {
        self.capture.as_ref()
    }

    pub fn map_response(
        self,
        present: impl FnOnce(ExecutionResponse) -> Result<ExecutionResponse, StreamPreparationFailure>,
    ) -> Result<Self, StreamPreparationFailure> {
        self.map_response_with_delivery(|mut response, state| {
            if let Some(state) = state {
                response.body = record_delivered(response.body, state);
            }
            present(response)
        })
    }

    /// Responses validates payloads before acknowledging delivery to its framer.
    pub(crate) fn map_response_with_delivery(
        mut self,
        present: impl FnOnce(
            ExecutionResponse,
            Option<Arc<Mutex<StreamInterception>>>,
        ) -> Result<ExecutionResponse, StreamPreparationFailure>,
    ) -> Result<Self, StreamPreparationFailure> {
        self.response = present(self.response, self.interception.clone())?;
        self.delivery_mapped = true;
        for name in [
            header::CONTENT_TYPE,
            header::CACHE_CONTROL,
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
        ] {
            for value in self.response.headers.get_all(&name) {
                self.protocol_headers.append(name.clone(), value.clone());
            }
        }
        Ok(self)
    }

    pub async fn bootstrap(self) -> Result<ExecutionResponse, StreamPreparationFailure> {
        let mut eager_headers = None;
        if self.eager_header_init
            && let Some(state) = &self.interception
        {
            eager_headers = Some(tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(cancellation_failure(&self.base_headers)),
                headers = async {
                    let mut state = state.lock().await;
                    state.finish(self.cancel.clone()).await;
                    // Direct plugins freeze downstream headers at init, before payload callbacks.
                    crate::http::common::downstream_headers_after_interceptors(
                        &self.base_headers,
                        state.headers(),
                        self.passthrough_headers,
                    )
                } => headers,
            });
        }
        let mut response = self.response;
        let mut input = if !self.delivery_mapped
            && let Some(state) = &self.interception
        {
            record_delivered(response.body, state.clone())
        } else {
            response.body
        }
        .into_data_stream();
        let first = loop {
            let chunk = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(cancellation_failure(&response.headers)),
                chunk = input.next() => chunk,
            };
            match chunk {
                Some(Ok(bytes)) if bytes.is_empty() => continue,
                Some(Ok(bytes)) => break Some(bytes),
                Some(Err(error)) => return Err(body_failure(&error, &response.headers)),
                None => break None,
            }
        };
        if let Some(state) = &self.interception {
            response.headers = match eager_headers {
                Some(headers) => headers,
                None => crate::http::common::downstream_headers_after_interceptors(
                    &self.base_headers,
                    state.lock().await.delivery_headers(),
                    self.passthrough_headers,
                ),
            };
            for name in self.protocol_headers.keys() {
                response.headers.remove(name);
                for value in self.protocol_headers.get_all(name) {
                    response.headers.append(name.clone(), value.clone());
                }
            }
        }
        response.body = Body::from_stream(stream::unfold(
            (first, input, self.capture),
            |(mut first, mut input, capture)| async move {
                let chunk = match first.take() {
                    Some(bytes) => Some(Ok(bytes)),
                    None => input.next().await,
                };
                chunk.map(|chunk| (chunk, (None, input, capture)))
            },
        ));
        Ok(response)
    }
}

fn intercepted_body(
    body: Body,
    state: Arc<Mutex<StreamInterception>>,
    cancel: CancellationToken,
    headers: HeaderMap,
) -> Body {
    let input = body.into_data_stream();
    Body::from_stream(stream::unfold(
        (input, state, cancel, headers, false),
        |(mut input, state, cancel, headers, mut ended)| async move {
            if ended {
                return None;
            }
            loop {
                let chunk = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        ended = true;
                        return Some((Err(io::Error::other(cancellation_failure(&headers))), (input, state, cancel, headers, ended)));
                    }
                    chunk = input.next() => chunk,
                };
                match chunk {
                    Some(Ok(bytes)) if bytes.is_empty() => continue,
                    Some(Ok(bytes)) => {
                        let result = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                ended = true;
                                return Some((Err(io::Error::other(cancellation_failure(&headers))), (input, state, cancel, headers, ended)));
                            }
                            result = async { state.lock().await.payload(bytes, cancel.clone()).await } => result,
                        };
                        if let Some(bytes) = result {
                            return Some((Ok(bytes), (input, state, cancel, headers, ended)));
                        }
                    }
                    Some(Err(error)) => {
                        ended = true;
                        let failure = body_failure(&error, &headers);
                        return Some((
                            Err(io::Error::other(failure)),
                            (input, state, cancel, headers, ended),
                        ));
                    }
                    None => {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                ended = true;
                                return Some((Err(io::Error::other(cancellation_failure(&headers))), (input, state, cancel, headers, ended)));
                            }
                            _ = async { state.lock().await.finish(cancel.clone()).await } => {}
                        }
                        return None;
                    }
                }
            }
        },
    ))
}

fn record_delivered(body: Body, state: Arc<Mutex<StreamInterception>>) -> Body {
    Body::from_stream(body.into_data_stream().then(move |chunk| {
        let state = state.clone();
        async move {
            if let Ok(bytes) = &chunk {
                state.lock().await.record_delivered(bytes.clone());
            }
            chunk
        }
    }))
}

fn cancellation_failure(headers: &HeaderMap) -> StreamPreparationFailure {
    StreamPreparationFailure::message(
        StatusCode::REQUEST_TIMEOUT,
        "request cancelled",
        headers.clone(),
        StreamFailureOrigin::Cancellation,
    )
}

fn body_failure(error: &axum::Error, headers: &HeaderMap) -> StreamPreparationFailure {
    if let Some(failure) = StreamPreparationFailure::from_body_error(error) {
        return failure;
    }
    let mut source: &(dyn Error + 'static) = error;
    let detail = loop {
        if let Some(detail) = source.downcast_ref::<crate::plugin::stream::StreamError>() {
            break Some(detail);
        }
        let Some(next) = source
            .downcast_ref::<io::Error>()
            .and_then(io::Error::get_ref)
            .map(|error| error as &(dyn Error + 'static))
            .or_else(|| source.source())
        else {
            break None;
        };
        source = next;
    };
    if let Some(detail) = detail {
        let mut error = crate::plugin::executor::execution_error(crate::plugin::PluginError::Rpc(
            crate::plugin::RpcError {
                code: detail.code.clone(),
                message: detail.message.clone(),
                retryable: detail.retryable,
                http_status: detail.http_status,
                retry_after_seconds: detail.retry_after_seconds,
                credential_scoped: detail.credential_scoped,
            },
        ));
        error.headers = headers.clone();
        return StreamPreparationFailure::new(error, StreamFailureOrigin::ExecutorChunk);
    }
    StreamPreparationFailure::message(
        StatusCode::INTERNAL_SERVER_ERROR,
        &error.to_string(),
        headers.clone(),
        StreamFailureOrigin::ExecutorChunk,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::stream::StreamError;

    #[test]
    fn plugin_stream_bootstrap_preserves_retry_classification() {
        for (code, status, scoped, credential_scoped, transient, truncated) in [
            ("credential_quota", 429, false, true, false, false),
            ("transient_rate_limit", 429, false, false, true, false),
            ("transient_rate_limit", 429, true, true, false, false),
            ("stream_truncated", 502, false, false, false, true),
        ] {
            let failure = body_failure(
                &axum::Error::new(io::Error::other(StreamError {
                    code: code.into(),
                    message: "plugin stream failed".into(),
                    http_status: status,
                    retryable: true,
                    retry_after_seconds: Some(3),
                    credential_scoped: scoped,
                })),
                &HeaderMap::new(),
            );
            assert_eq!(failure.origin, StreamFailureOrigin::ExecutorChunk);
            assert_eq!(failure.error.status, status);
            assert_eq!(failure.error.credential_scoped, credential_scoped);
            assert_eq!(failure.error.transient_rate_limit, transient);
            assert_eq!(failure.error.stream_truncated, truncated);
            assert_eq!(failure.error.request_scoped, truncated);
            assert_eq!(failure.error.retry_after, Some(std::time::Duration::from_secs(3)));
            let wire: serde_json::Value = serde_json::from_slice(&failure.error.body).unwrap();
            assert_eq!(wire["error"]["code"], code);
        }
    }
}
