use crate::config::Config;
use axum::{
    Router,
    body::Body,
    extract::State,
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use http::{HeaderValue, Request, StatusCode, Version, header};
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use std::{
    error::Error,
    pin::Pin,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

#[derive(Clone, Copy)]
pub struct RequestBodyLimit(pub usize);

#[derive(Clone, Copy)]
pub(crate) struct CloseOnAbort;

#[derive(Debug, thiserror::Error)]
#[error("http: request body too large")]
struct BodyTooLarge;

pub fn is_too_large(mut error: &(dyn Error + 'static)) -> bool {
    loop {
        if error.is::<BodyTooLarge>() || error.is::<http_body_util::LengthLimitError>() {
            return true;
        }
        match error.source() {
            Some(source) => error = source,
            None => return false,
        }
    }
}

/// Outermost router layer: rejected requests must not be drained for keep-alive.
pub fn apply(router: Router, config: Arc<RwLock<Arc<Config>>>) -> Router {
    router
        .layer(axum::extract::DefaultBodyLimit::disable())
        .layer(middleware::from_fn_with_state(config, limit_request_body))
}

async fn limit_request_body(
    State(config): State<Arc<RwLock<Arc<Config>>>>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    let max = config
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .value["max-request-body-bytes"]
        .as_u64()
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(0);
    request.extensions_mut().insert(RequestBodyLimit(max));
    let length = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    let http1 = matches!(request.version(), Version::HTTP_10 | Version::HTTP_11);
    if max > 0 && length.is_some_and(|length| length > max as u64) {
        let mut response = (
            StatusCode::PAYLOAD_TOO_LARGE,
            axum::Json(serde_json::json!({"error":"http: request body too large"})),
        )
            .into_response();
        if http1 {
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("close"));
        }
        return response;
    }
    let has_body = !request.body().is_end_stream() || length.is_some_and(|length| length > 0);
    if !has_body {
        return next.run(request).await;
    }
    let complete = Arc::new(AtomicBool::new(length == Some(0)));
    let (parts, body) = request.into_parts();
    request = Request::from_parts(
        parts,
        Body::new(TrackedBody {
            inner: body,
            complete: complete.clone(),
            length,
            read: 0,
            remaining: (max > 0).then_some(max),
            exceeded: false,
        }),
    );
    let mut response = next.run(request).await;
    if http1
        && response.status().as_u16() >= 200
        && (!complete.load(Ordering::Relaxed)
            || response.extensions().get::<CloseOnAbort>().is_some())
    {
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

struct TrackedBody {
    inner: Body,
    complete: Arc<AtomicBool>,
    length: Option<u64>,
    read: u64,
    remaining: Option<usize>,
    exceeded: bool,
}

impl HttpBody for TrackedBody {
    type Data = bytes::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.exceeded {
            return Poll::Ready(Some(Err(axum::Error::new(BodyTooLarge))));
        }
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Ready(None) => {
                self.complete.store(true, Ordering::Relaxed);
                Poll::Ready(None)
            }
            Poll::Ready(Some(Ok(frame))) => {
                let mut data = match frame.into_data() {
                    Ok(data) => data,
                    Err(frame) => return Poll::Ready(Some(Ok(frame))),
                };
                self.read += data.len() as u64;
                if self.length.is_some_and(|length| self.read >= length) {
                    self.complete.store(true, Ordering::Relaxed);
                }
                if let Some(remaining) = self.remaining {
                    if data.len() > remaining {
                        self.exceeded = true;
                        if remaining == 0 {
                            return Poll::Ready(Some(Err(axum::Error::new(BodyTooLarge))));
                        }
                        data.truncate(remaining);
                    }
                    self.remaining = Some(remaining - data.len());
                }
                Poll::Ready(Some(Ok(Frame::data(data))))
            }
            other => other,
        }
    }

    fn is_end_stream(&self) -> bool {
        !self.exceeded && self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let mut hint = self.inner.size_hint();
        if let Some(remaining) = self.remaining {
            let upper = hint.upper().unwrap_or(u64::MAX).min(remaining as u64);
            hint.set_lower(hint.lower().min(upper));
            hint.set_upper(upper);
        }
        hint
    }
}
