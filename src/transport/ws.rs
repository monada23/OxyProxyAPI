use super::{ClientKey, Transport, TransportError, TransportRequest, TransportResponse};
use axum::body::Body;
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use std::ops::DerefMut;
use tokio_util::sync::CancellationToken;
use wreq::header::OrigHeaderMap;

pub enum WebSocketUpgrade {
    Connected {
        socket: wreq::ws::WebSocket,
        headers: HeaderMap,
    },
    Rejected(TransportResponse),
}

impl Transport {
    pub async fn websocket(
        &self,
        request: TransportRequest,
        cancel: CancellationToken,
    ) -> Result<WebSocketUpgrade, TransportError> {
        if request.method != Method::GET || !request.body.is_empty() {
            return Err(TransportError::Invalid(
                "WebSocket HTTP/1 handshake requires GET and an empty body".into(),
            ));
        }
        let profile = request
            .tls
            .as_ref()
            .map_or(request.profile, |tls| tls.profile);
        let client = self.client(ClientKey {
            profile,
            proxy: request.proxy,
            tls: request.tls,
            pool: request.pool,
        })?;
        let mut ordered = OrigHeaderMap::new();
        for name in request.ordered_headers {
            ordered.insert(name);
        }
        let mut headers = request.headers;
        let protocols: Vec<String> = headers.get_all("sec-websocket-protocol").iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(',')).map(str::trim).filter(|value| !value.is_empty())
            .map(str::to_owned).collect();
        headers.remove("sec-websocket-protocol");
        let mut builder = client.websocket(request.uri).headers(headers);
        if !protocols.is_empty() { builder = builder.protocols(protocols); }
        if !ordered.is_empty() {
            builder = builder.orig_headers(ordered);
        }
        let timeout = request.timeout.or(self.config.request_timeout);
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(TransportError::Io(std::io::Error::new(std::io::ErrorKind::Interrupted, "WebSocket upgrade canceled"))),
            result = async {
                let response = if let Some(timeout) = timeout {
                    tokio::time::timeout(timeout, builder.send()).await.map_err(|_| TransportError::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, "WebSocket upgrade timed out")))??
                } else { builder.send().await? };
                let status = response.status();
                let headers = response.headers().clone();
                if status != StatusCode::SWITCHING_PROTOCOLS {
                    let chunks = futures_util::stream::try_unfold(response, |mut response| async move {
                        while let Some(frame) = response.deref_mut().frame().await {
                            if let Ok(bytes) = frame?.into_data() { return Ok(Some((bytes, response))); }
                        }
                        Ok::<_, wreq::Error>(None)
                    });
                    return Ok(WebSocketUpgrade::Rejected(TransportResponse { status, headers, body: Body::from_stream(chunks) }));
                }
                let socket = response.into_websocket().await?;
                Ok(WebSocketUpgrade::Connected { socket, headers })
            } => result,
        }
    }
}
