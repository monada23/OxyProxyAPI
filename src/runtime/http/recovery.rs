use axum::{
    body::Body,
    extract::Request,
    middleware::Next,
    response::{IntoResponse, Response},
};
use futures_util::FutureExt;
use http::StatusCode;
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use std::{
    panic::AssertUnwindSafe,
    pin::Pin,
    task::{Context, Poll},
};

pub(super) async fn recover(request: Request, next: Next) -> Response {
    match AssertUnwindSafe(next.run(request)).catch_unwind().await {
        Ok(response) => {
            let (parts, body) = response.into_parts();
            if body.is_end_stream() {
                Response::from_parts(parts, body)
            } else {
                Response::from_parts(
                    parts,
                    Body::new(RecoveryBody {
                        body,
                        failed: false,
                    }),
                )
            }
        }
        Err(_) => {
            tracing::error!("recovered from panic while handling HTTP request");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

struct RecoveryBody {
    body: Body,
    failed: bool,
}

impl HttpBody for RecoveryBody {
    type Data = bytes::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.failed {
            return Poll::Ready(None);
        }
        match std::panic::catch_unwind(AssertUnwindSafe(|| Pin::new(&mut self.body).poll_frame(cx)))
        {
            Ok(frame) => frame,
            Err(_) => {
                self.failed = true;
                tracing::error!("recovered from panic after HTTP response headers were committed");
                Poll::Ready(Some(Err(axum::Error::new(std::io::Error::other(
                    "HTTP response body panicked",
                )))))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.failed || self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, body::to_bytes, routing::get};
    use bytes::Bytes;
    use http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn handler_panics_return_empty_500_and_a_following_request_succeeds() {
        let routes = Router::new()
            .route(
                "/panic",
                get(|| async {
                    panic!("fixture handler panic");
                    #[allow(unreachable_code)]
                    ""
                }),
            )
            .route("/ok", get(|| async { "ok" }));
        let routes = super::super::finish_router(
            routes,
            std::sync::Arc::new(std::sync::RwLock::new(std::sync::Arc::new(
                crate::config::Config::parse_yaml(b"{}").unwrap(),
            ))),
            false,
        );
        let response = routes
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/panic")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response.headers()[http::header::ACCESS_CONTROL_ALLOW_ORIGIN],
            "*"
        );
        assert_eq!(
            to_bytes(response.into_body(), 1024).await.unwrap(),
            Bytes::new()
        );
        let response = routes
            .oneshot(Request::builder().uri("/ok").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(to_bytes(response.into_body(), 1024).await.unwrap(), "ok");
    }

    #[tokio::test]
    async fn streaming_panic_preserves_delivered_bytes_and_terminates_with_body_error() {
        use futures_util::StreamExt;
        let stream =
            futures_util::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"delivered"))])
                .chain(futures_util::stream::once(async {
                    panic!("fixture stream panic");
                    #[allow(unreachable_code)]
                    Ok(Bytes::new())
                }));
        let mut body = RecoveryBody {
            body: Body::from_stream(stream),
            failed: false,
        };
        let first = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.into_data().unwrap(), "delivered");
        let error = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("HTTP response body panicked"));
        assert!(body.is_end_stream());
    }
}
