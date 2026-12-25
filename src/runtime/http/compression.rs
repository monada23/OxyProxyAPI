//! Downstream compression follows CPA's internal/api/response_compression.go (MIT).
use crate::config::Config;
use axum::{
    Router,
    body::Body,
    extract::State,
    middleware::{self, Next},
    response::Response,
};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use std::{
    collections::VecDeque,
    io::{self, Write},
    pin::Pin,
    sync::{Arc, RwLock},
    task::{Context, Poll},
};

type ConfigState = Arc<RwLock<Arc<Config>>>;

pub(super) fn apply(router: Router, config: ConfigState) -> Router {
    router.layer(middleware::from_fn_with_state(config, compress))
}

async fn compress(
    State(config): State<ConfigState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let (enabled, mut minimum) = {
        let config = config.read().unwrap_or_else(|error| error.into_inner());
        let settings = &config.value["response-compression"];
        (
            settings["enabled"].as_bool().unwrap_or(true),
            settings["min-bytes"]
                .as_u64()
                .filter(|value| *value > 0)
                .unwrap_or(1024),
        )
    };
    if !enabled
        || request.headers().get(header::UPGRADE).is_some_and(|value| {
            value
                .as_bytes()
                .trim_ascii()
                .eq_ignore_ascii_case(b"websocket")
        })
    {
        return next.run(request).await;
    }
    let (encoding, identity) = negotiate(request.headers());
    let head = request.method() == Method::HEAD;
    if !identity {
        minimum = 0;
    }
    let mut response = next.run(request).await;
    merge_vary(response.headers_mut());
    let Some(encoding) = encoding.filter(|_| !head) else {
        return response;
    };
    let status = response.status();
    if status.as_u16() < 200
        || matches!(
            status,
            StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED | StatusCode::PARTIAL_CONTENT
        )
        || response
            .headers()
            .get(header::CONTENT_ENCODING)
            .is_some_and(|value| !value.is_empty())
    {
        return response;
    }
    let (mut parts, mut body) = response.into_parts();
    let mut prefix = VecDeque::new();
    let mut size = 0u64;
    let compressible = loop {
        let media_type = parts
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let has_type = !media_type.is_empty();
        if has_type {
            if !(media_type
                .get(..5)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("text/"))
                || media_type.eq_ignore_ascii_case("application/json")
                || (media_type
                    .get(..12)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("application/"))
                    && media_type
                        .get(media_type.len().saturating_sub(5)..)
                        .is_some_and(|suffix| suffix.eq_ignore_ascii_case("+json")))
                || media_type.eq_ignore_ascii_case("application/javascript")
                || media_type.eq_ignore_ascii_case("image/svg+xml"))
            {
                break false;
            }
            if media_type.eq_ignore_ascii_case("text/event-stream") {
                break true;
            }
            if parts
                .headers
                .get(header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<i64>().ok())
                .is_some_and(|length| length >= 0 && (length as u64) < minimum)
            {
                break false;
            }
            if size >= minimum {
                break true;
            }
        }
        match body.frame().await {
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref() {
                    // Presentation emits an empty frame after an explicitly flushed heartbeat.
                    if data.is_empty() {
                        break size >= minimum;
                    }
                    size = size.saturating_add(data.len() as u64);
                    if !has_type {
                        parts
                            .headers
                            .insert(header::CONTENT_TYPE, HeaderValue::from_static(sniff(data)));
                    }
                }
                let trailers = frame.is_trailers();
                prefix.push_back(Ok(frame));
                if trailers {
                    break false;
                }
            }
            Some(Err(error)) => {
                prefix.push_back(Err(error));
                break false;
            }
            None => break false,
        }
    };
    if !prefix.is_empty() {
        body = Body::new(ReplayBody {
            inner: body,
            prefix,
        });
    }
    if compressible {
        // Construct before changing headers: an encoder failure must leave a valid identity response.
        match Encoder::new(encoding) {
            Ok(encoder) => {
                parts.headers.remove(header::CONTENT_LENGTH);
                parts
                    .headers
                    .insert(header::CONTENT_ENCODING, HeaderValue::from_static(encoding));
                body = Body::new(CompressedBody {
                    inner: body,
                    encoder: Some(encoder),
                    trailer: None,
                    done: false,
                });
            }
            Err(error) => tracing::error!(%error, "create response compression encoder"),
        }
    }
    Response::from_parts(parts, body)
}

fn negotiate(headers: &HeaderMap) -> (Option<&'static str>, bool) {
    // Last occurrence wins, including repeated field lines, as in CPA's joined header parser.
    let mut qualities = [None; 4];
    for value in headers.get_all(header::ACCEPT_ENCODING) {
        for token in value.as_bytes().split(|byte| *byte == b',') {
            let mut parts = token.split(|byte| *byte == b';');
            let name = parts.next().unwrap_or_default().trim_ascii();
            let index = if name.eq_ignore_ascii_case(b"zstd") {
                0
            } else if name.eq_ignore_ascii_case(b"gzip") {
                1
            } else if name.eq_ignore_ascii_case(b"identity") {
                2
            } else if name == b"*" {
                3
            } else {
                continue;
            };
            let mut quality = 1.0;
            for parameter in parts {
                let Some(equal) = parameter.iter().position(|byte| *byte == b'=') else {
                    continue;
                };
                if parameter[..equal].trim_ascii().eq_ignore_ascii_case(b"q") {
                    quality = std::str::from_utf8(parameter[equal + 1..].trim_ascii())
                        .ok()
                        .and_then(|value| value.parse::<f64>().ok())
                        .filter(|value| (0.0..=1.0).contains(value))
                        .unwrap_or(0.0);
                }
            }
            qualities[index] = Some(quality);
        }
    }
    let identity = qualities[2].map_or_else(|| qualities[3].is_none_or(|q| q > 0.0), |q| q > 0.0);
    let zstd = qualities[0].or(qualities[3]).unwrap_or(0.0);
    let gzip = qualities[1].or(qualities[3]).unwrap_or(0.0);
    (
        if zstd > 0.0 && zstd >= gzip {
            Some("zstd")
        } else if gzip > 0.0 {
            Some("gzip")
        } else {
            None
        },
        identity,
    )
}

fn merge_vary(headers: &mut HeaderMap) {
    // Preserve opaque header bytes rather than dropping an existing cache restriction.
    if headers
        .get_all(header::VARY)
        .iter()
        .any(|value| value.to_str().is_err())
    {
        headers.append(header::VARY, HeaderValue::from_static("Accept-Encoding"));
        return;
    }
    let mut tokens: Vec<&str> = Vec::new();
    for value in headers.get_all(header::VARY) {
        for token in value
            .to_str()
            .unwrap()
            .split(',')
            .map(str::trim)
            .filter(|token| !token.is_empty())
        {
            if !tokens
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(token))
            {
                tokens.push(token);
            }
        }
    }
    if !tokens
        .iter()
        .any(|token| token.eq_ignore_ascii_case("Accept-Encoding"))
    {
        tokens.push("Accept-Encoding");
    }
    let value =
        HeaderValue::from_str(&tokens.join(", ")).expect("Vary tokens came from valid headers");
    headers.insert(header::VARY, value);
}

struct ReplayBody {
    inner: Body,
    prefix: VecDeque<Result<Frame<Bytes>, axum::Error>>,
}

impl HttpBody for ReplayBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if let Some(frame) = self.prefix.pop_front() {
            Poll::Ready(Some(frame))
        } else {
            Pin::new(&mut self.inner).poll_frame(cx)
        }
    }

    fn is_end_stream(&self) -> bool {
        self.prefix.is_empty() && self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let bytes = self
            .prefix
            .iter()
            .filter_map(|frame| frame.as_ref().ok()?.data_ref())
            .map(|data| data.len() as u64)
            .sum::<u64>();
        let inner = self.inner.size_hint();
        let mut hint = SizeHint::new();
        hint.set_lower(inner.lower().saturating_add(bytes));
        if let Some(upper) = inner.upper().and_then(|upper| upper.checked_add(bytes)) {
            hint.set_upper(upper);
        }
        hint
    }
}

enum Encoder {
    Gzip(flate2::write::GzEncoder<Vec<u8>>),
    Zstd(zstd::stream::write::Encoder<'static, Vec<u8>>),
}

impl Encoder {
    fn new(encoding: &str) -> io::Result<Self> {
        if encoding == "gzip" {
            Ok(Self::Gzip(flate2::write::GzEncoder::new(
                Vec::new(),
                flate2::Compression::default(),
            )))
        } else {
            let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 0)?;
            encoder.window_log(20)?;
            Ok(Self::Zstd(encoder))
        }
    }

    fn write(&mut self, data: &[u8]) -> io::Result<Bytes> {
        // A body frame is the Rust streaming flush boundary; never wait for the next SSE event.
        let output = match self {
            Self::Gzip(encoder) => {
                encoder.write_all(data)?;
                encoder.flush()?;
                std::mem::take(encoder.get_mut())
            }
            Self::Zstd(encoder) => {
                encoder.write_all(data)?;
                encoder.flush()?;
                std::mem::take(encoder.get_mut())
            }
        };
        Ok(Bytes::from(output))
    }

    fn finish(self) -> io::Result<Bytes> {
        match self {
            Self::Gzip(encoder) => encoder.finish().map(Bytes::from),
            Self::Zstd(encoder) => encoder.finish().map(Bytes::from),
        }
    }
}

struct CompressedBody {
    inner: Body,
    encoder: Option<Encoder>,
    trailer: Option<Frame<Bytes>>,
    done: bool,
}

impl HttpBody for CompressedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if self.done {
            return Poll::Ready(None);
        }
        if self.trailer.is_some() {
            // HTTP consumers may stop at trailers, so settle the source before delivering them.
            let frame = std::task::ready!(Pin::new(&mut self.inner).poll_frame(cx));
            self.done = true;
            return Poll::Ready(match frame {
                None => self.trailer.take().map(Ok),
                Some(frame) => {
                    self.trailer = None;
                    Some(Err(match frame {
                        Err(error) => error,
                        Ok(_) => {
                            axum::Error::new(io::Error::other("response body frame after trailers"))
                        }
                    }))
                }
            });
        }
        match std::task::ready!(Pin::new(&mut self.inner).poll_frame(cx)) {
            Some(Err(error)) => {
                self.encoder = None;
                self.done = true;
                Poll::Ready(Some(Err(error)))
            }
            Some(Ok(frame)) => match frame.into_data() {
                Ok(data) => {
                    let result = self
                        .encoder
                        .as_mut()
                        .unwrap()
                        .write(&data)
                        .map(Frame::data)
                        .map_err(axum::Error::new);
                    if result.is_err() {
                        self.encoder = None;
                        self.done = true;
                    }
                    Poll::Ready(Some(result))
                }
                Err(trailer) => {
                    self.trailer = Some(trailer);
                    let result = self
                        .encoder
                        .take()
                        .unwrap()
                        .finish()
                        .map(Frame::data)
                        .map_err(axum::Error::new);
                    if result.is_err() {
                        self.trailer = None;
                        self.done = true;
                    }
                    Poll::Ready(Some(result))
                }
            },
            None => {
                self.done = true;
                Poll::Ready(Some(
                    self.encoder
                        .take()
                        .unwrap()
                        .finish()
                        .map(Frame::data)
                        .map_err(axum::Error::new),
                ))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.done && self.trailer.is_none()
    }
}

// Go's http.DetectContentType signatures, limited to the same first 512 bytes.
fn sniff(data: &[u8]) -> &'static str {
    let data = &data[..data.len().min(512)];
    let text = &data[data
        .iter()
        .take_while(|byte| matches!(**byte, b'\t' | b'\n' | 12 | b'\r' | b' '))
        .count()..];
    for tag in [
        "<!DOCTYPE HTML",
        "<HTML",
        "<HEAD",
        "<SCRIPT",
        "<IFRAME",
        "<H1",
        "<DIV",
        "<FONT",
        "<TABLE",
        "<A",
        "<STYLE",
        "<TITLE",
        "<B",
        "<BODY",
        "<BR",
        "<P",
        "<!--",
    ] {
        if text
            .get(..tag.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(tag.as_bytes()))
            && text
                .get(tag.len())
                .is_some_and(|byte| matches!(byte, b' ' | b'>'))
        {
            return "text/html; charset=utf-8";
        }
    }
    if text.starts_with(b"<?xml") {
        return "text/xml; charset=utf-8";
    }
    if data.len() >= 4 {
        if data.starts_with(b"\xfe\xff") {
            return "text/plain; charset=utf-16be";
        }
        if data.starts_with(b"\xff\xfe") {
            return "text/plain; charset=utf-16le";
        }
        if data.starts_with(b"\xef\xbb\xbf") {
            return "text/plain; charset=utf-8";
        }
    }
    for (signature, media_type) in [
        (b"%PDF-".as_slice(), "application/pdf"),
        (b"%!PS-Adobe-", "application/postscript"),
        (b"\0\0\x01\0", "image/x-icon"),
        (b"\0\0\x02\0", "image/x-icon"),
        (b"BM", "image/bmp"),
        (b"GIF87a", "image/gif"),
        (b"GIF89a", "image/gif"),
        (b"\x89PNG\r\n\x1a\n", "image/png"),
        (b"\xff\xd8\xff", "image/jpeg"),
        (b"ID3", "audio/mpeg"),
        (b"OggS\0", "application/ogg"),
        (b"MThd\0\0\0\x06", "audio/midi"),
        (b"\x1a\x45\xdf\xa3", "video/webm"),
        (b"\0\x01\0\0", "font/ttf"),
        (b"OTTO", "font/otf"),
        (b"ttcf", "font/collection"),
        (b"wOFF", "font/woff"),
        (b"wOF2", "font/woff2"),
        (b"\x1f\x8b\x08", "application/x-gzip"),
        (b"PK\x03\x04", "application/zip"),
        (b"Rar!\x1a\x07\0", "application/x-rar-compressed"),
        (b"Rar!\x1a\x07\x01\0", "application/x-rar-compressed"),
        (b"\0asm", "application/wasm"),
    ] {
        if data.starts_with(signature) {
            return media_type;
        }
    }
    if data.len() >= 12 {
        if data.starts_with(b"RIFF") {
            if data.get(8..14) == Some(b"WEBPVP") {
                return "image/webp";
            }
            if &data[8..12] == b"AVI " {
                return "video/avi";
            }
            if &data[8..12] == b"WAVE" {
                return "audio/wave";
            }
        }
        if data.starts_with(b"FORM") && &data[8..12] == b"AIFF" {
            return "audio/aiff";
        }
        let size = u32::from_be_bytes(data[..4].try_into().unwrap()) as usize;
        if size >= 12
            && size <= data.len()
            && size % 4 == 0
            && &data[4..8] == b"ftyp"
            && (8..size)
                .step_by(4)
                .any(|offset| offset != 12 && &data[offset..offset + 3] == b"mp4")
        {
            return "video/mp4";
        }
    }
    if data.get(34..36) == Some(b"LP") {
        return "application/vnd.ms-fontobject";
    }
    if text
        .iter()
        .any(|byte| matches!(byte, 0..=8 | 11 | 14..=26 | 28..=31))
    {
        "application/octet-stream"
    } else {
        "text/plain; charset=utf-8"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    use std::{
        io::Read,
        sync::{
            Mutex,
            atomic::{AtomicBool, Ordering},
        },
    };
    use tower::ServiceExt;

    fn config(yaml: &str) -> ConfigState {
        Arc::new(RwLock::new(Arc::new(
            Config::parse_yaml(yaml.as_bytes()).unwrap(),
        )))
    }

    async fn response(
        response: Response,
        accept: &str,
        method: Method,
        upgrade: bool,
        config: ConfigState,
    ) -> Response {
        let response = Arc::new(Mutex::new(Some(response)));
        let router = apply(
            Router::new().route(
                "/",
                axum::routing::any(move || {
                    let response = response.clone();
                    async move { response.lock().unwrap().take().unwrap() }
                }),
            ),
            config,
        );
        let mut request = Request::builder()
            .method(method)
            .uri("/")
            .header(header::ACCEPT_ENCODING, accept);
        if upgrade {
            request = request.header(header::UPGRADE, " WebSocket ");
        }
        router
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    fn decoded(encoding: &str, bytes: &[u8]) -> Vec<u8> {
        match encoding {
            "gzip" => {
                let mut output = Vec::new();
                flate2::read::GzDecoder::new(bytes)
                    .read_to_end(&mut output)
                    .unwrap();
                output
            }
            "zstd" => zstd::stream::decode_all(bytes).unwrap(),
            _ => bytes.to_vec(),
        }
    }

    #[test]
    fn quality_wildcard_identity_and_last_occurrence() {
        for (accept, expected, identity) in [
            ("", None, true),
            ("identity", None, true),
            ("br", None, true),
            ("gzip", Some("gzip"), true),
            ("ZSTD", Some("zstd"), true),
            ("gzip;q=1,zstd;q=.5", Some("gzip"), true),
            ("gzip;q=.5,zstd;q=.5", Some("zstd"), true),
            ("identity;q=1,gzip;q=.1", Some("gzip"), true),
            ("*;q=.5", Some("zstd"), true),
            ("*;q=1,zstd;q=0", Some("gzip"), true),
            ("*;q=1,zstd;q=0,gzip;q=0", None, true),
            ("gzip,*;q=0", Some("gzip"), false),
            ("gzip,*;q=0,identity;q=1", Some("gzip"), true),
            ("gzip,identity;q=0", Some("gzip"), false),
            ("identity;q=0,*;q=0", None, false),
            ("zstd;q=invalid,gzip;q=2", None, true),
            ("zstd;q=NaN,gzip;q=-1", None, true),
            ("gzip;q=1;q=0,zstd;q=0", None, true),
            ("gzip;q=0,gzip;q=.7", Some("gzip"), true),
            ("gzip; Q = .7;unknown=0", Some("gzip"), true),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::ACCEPT_ENCODING,
                HeaderValue::from_str(accept).unwrap(),
            );
            assert_eq!(negotiate(&headers), (expected, identity), "{accept}");
        }
        let mut headers = HeaderMap::new();
        headers.append(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        headers.append(
            header::ACCEPT_ENCODING,
            HeaderValue::from_static("gzip;q=0,zstd"),
        );
        assert_eq!(negotiate(&headers), (Some("zstd"), true));
    }

    #[tokio::test]
    async fn roundtrip_size_status_type_and_header_contract() {
        let large = "response text ".repeat(128);
        for (accept, content_type, status, payload, length, expected) in [
            (
                "gzip",
                "application/json",
                StatusCode::OK,
                large.as_str(),
                None,
                "gzip",
            ),
            (
                "zstd",
                "text/plain",
                StatusCode::OK,
                large.as_str(),
                Some(large.len()),
                "zstd",
            ),
            (
                "gzip,zstd",
                "application/problem+json; charset=utf-8",
                StatusCode::BAD_REQUEST,
                large.as_str(),
                None,
                "zstd",
            ),
            (
                "gzip",
                "application/javascript",
                StatusCode::OK,
                large.as_str(),
                None,
                "gzip",
            ),
            (
                "gzip",
                "image/svg+xml",
                StatusCode::OK,
                large.as_str(),
                None,
                "gzip",
            ),
            ("gzip", "application/json", StatusCode::OK, "{}", None, ""),
            (
                "gzip",
                "application/json",
                StatusCode::OK,
                large.as_str(),
                Some(2),
                "",
            ),
            (
                "gzip,identity;q=0",
                "application/json",
                StatusCode::OK,
                "{}",
                Some(2),
                "gzip",
            ),
            (
                "gzip,*;q=0",
                "application/json",
                StatusCode::OK,
                "{}",
                None,
                "gzip",
            ),
            (
                "gzip,*;q=0,identity;q=1",
                "application/json",
                StatusCode::OK,
                "{}",
                None,
                "",
            ),
            (
                "br",
                "application/json",
                StatusCode::OK,
                large.as_str(),
                None,
                "",
            ),
            (
                "identity;q=0,*;q=0",
                "application/json",
                StatusCode::OK,
                "{}",
                None,
                "",
            ),
            (
                "gzip",
                "image/png",
                StatusCode::OK,
                large.as_str(),
                None,
                "",
            ),
            (
                "gzip",
                "application/octet-stream",
                StatusCode::OK,
                large.as_str(),
                None,
                "",
            ),
            (
                "gzip",
                "application/json",
                StatusCode::PARTIAL_CONTENT,
                large.as_str(),
                None,
                "",
            ),
            (
                "gzip",
                "application/json",
                StatusCode::NO_CONTENT,
                "",
                None,
                "",
            ),
            (
                "gzip",
                "application/json",
                StatusCode::NOT_MODIFIED,
                "",
                None,
                "",
            ),
            (
                "gzip",
                "application/json",
                StatusCode::EARLY_HINTS,
                "",
                None,
                "",
            ),
        ] {
            let chunks = payload
                .as_bytes()
                .chunks(13)
                .map(Bytes::copy_from_slice)
                .collect::<Vec<_>>();
            let mut input = Response::builder()
                .status(status)
                .header(header::CONTENT_TYPE, content_type)
                .header(header::VARY, "Origin, accept-encoding")
                .header(header::VARY, "ACCEPT-ENCODING, Origin")
                .header(header::CACHE_CONTROL, "private, no-store")
                .header(header::SET_COOKIE, "secret=unchanged; Secure; HttpOnly");
            if let Some(length) = length {
                input = input.header(header::CONTENT_LENGTH, length);
            }
            let output = response(
                input
                    .body(Body::from_stream(stream::iter(
                        chunks.into_iter().map(Ok::<_, io::Error>),
                    )))
                    .unwrap(),
                accept,
                Method::GET,
                false,
                config("port: 8317"),
            )
            .await;
            assert_eq!(output.status(), status);
            assert_eq!(
                output
                    .headers()
                    .get(header::CONTENT_ENCODING)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or(""),
                expected,
                "{accept} {content_type} {status} length={length:?}"
            );
            assert_eq!(output.headers()[header::VARY], "Origin, accept-encoding");
            assert_eq!(output.headers()[header::CACHE_CONTROL], "private, no-store");
            assert_eq!(
                output.headers()[header::SET_COOKIE],
                "secret=unchanged; Secure; HttpOnly"
            );
            if !expected.is_empty() {
                assert!(!output.headers().contains_key(header::CONTENT_LENGTH));
            } else if let Some(length) = length {
                assert_eq!(output.headers()[header::CONTENT_LENGTH], length.to_string());
            }
            let bytes = output.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(decoded(expected, &bytes), payload.as_bytes());
        }
    }

    #[tokio::test]
    async fn live_config_defaults_legacy_and_v8_presence() {
        let config = config("port: 8317");
        let payload = "x".repeat(1024);
        let handler_payload = payload.clone();
        let router = apply(
            Router::new().route(
                "/",
                axum::routing::get(move || {
                    let payload = handler_payload.clone();
                    async move { ([(header::CONTENT_TYPE, "text/plain")], payload) }
                }),
            ),
            config.clone(),
        );
        for (yaml, expected, vary) in [
            ("port: 8317", "gzip", true),
            ("response-compression: {enabled: false}", "", false),
            ("response-compression: {min-bytes: 1025}", "", true),
            ("response-compression: {min-bytes: -1}", "gzip", true),
            ("response-compression: {min-bytes: 0}", "gzip", true),
            (
                "config-version: 8\nserver:\n  response-compression: {enabled: false}",
                "",
                false,
            ),
            (
                "config-version: 8\nresponse-compression: {enabled: false}\nserver:\n  response-compression: {enabled: true, min-bytes: 1}",
                "gzip",
                true,
            ),
        ] {
            *config.write().unwrap() = Arc::new(Config::parse_yaml(yaml.as_bytes()).unwrap());
            let request = Request::builder()
                .uri("/")
                .header(header::ACCEPT_ENCODING, "gzip")
                .body(Body::empty())
                .unwrap();
            let output = router.clone().oneshot(request).await.unwrap();
            assert_eq!(output.headers().contains_key(header::VARY), vary, "{yaml}");
            assert_eq!(
                output
                    .headers()
                    .get(header::CONTENT_ENCODING)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or(""),
                expected,
                "{yaml}"
            );
            assert_eq!(
                decoded(
                    expected,
                    &output.into_body().collect().await.unwrap().to_bytes()
                ),
                payload.as_bytes()
            );
        }
    }

    #[tokio::test]
    async fn head_upgrade_encoded_and_empty_vary() {
        for (method, upgrade, encoding, status, expected_vary) in [
            (
                Method::HEAD,
                false,
                "",
                StatusCode::OK,
                "Origin, Accept-Encoding",
            ),
            (Method::GET, true, "", StatusCode::OK, "Origin"),
            (
                Method::GET,
                false,
                "br",
                StatusCode::OK,
                "Origin, Accept-Encoding",
            ),
            (
                Method::GET,
                false,
                "",
                StatusCode::NO_CONTENT,
                "Origin, Accept-Encoding",
            ),
            (
                Method::GET,
                false,
                "",
                StatusCode::OK,
                "Origin, Accept-Encoding",
            ),
        ] {
            let mut input = Response::builder()
                .status(status)
                .header(header::VARY, "Origin");
            if !encoding.is_empty() {
                input = input.header(header::CONTENT_ENCODING, encoding);
            }
            let output = response(
                input.body(Body::empty()).unwrap(),
                "gzip",
                method,
                upgrade,
                config("port: 8317"),
            )
            .await;
            assert_eq!(output.headers()[header::VARY], expected_vary);
            assert_eq!(
                output
                    .headers()
                    .get(header::CONTENT_ENCODING)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or(""),
                encoding
            );
        }
    }

    #[test]
    fn go_content_type_sniffing() {
        for (bytes, expected) in [
            (b"{\"json\":true}".as_slice(), "text/plain; charset=utf-8"),
            (b" \t<html>hello", "text/html; charset=utf-8"),
            (b"<?xml version=\"1\"?>", "text/xml; charset=utf-8"),
            (b"\x0b<html>hello", "application/octet-stream"),
            (b"%PDF-1.7", "application/pdf"),
            (b"GIF89a", "image/gif"),
            (b"\xff\xfe\0\0", "text/plain; charset=utf-16le"),
            (b"\0binary", "application/octet-stream"),
            (b"", "text/plain; charset=utf-8"),
        ] {
            assert_eq!(sniff(bytes), expected);
        }
    }

    #[tokio::test]
    async fn missing_content_type_is_sniffed_without_losing_first_frame() {
        for (payload, expected) in [
            ("hello ".repeat(256), "gzip"),
            ("%PDF-".to_owned() + &"x".repeat(2048), ""),
        ] {
            let input = Response::new(Body::from(payload.clone()));
            let output = response(input, "gzip", Method::GET, false, config("port: 8317")).await;
            assert_eq!(
                output.headers()[header::CONTENT_TYPE],
                sniff(payload.as_bytes())
            );
            let bytes = output.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(decoded(expected, &bytes), payload.as_bytes());
        }
    }

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn sse_flushes_each_event_and_keeps_backpressure_and_drop_ownership() {
        for encoding in ["gzip", "zstd"] {
            let dropped = Arc::new(AtomicBool::new(false));
            let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes, io::Error>>(1);
            let stream = stream::unfold(
                (receiver, DropFlag(dropped.clone())),
                |(mut receiver, guard)| async move {
                    receiver.recv().await.map(|item| (item, (receiver, guard)))
                },
            );
            let input = Response::builder()
                .header(header::CONTENT_TYPE, "text/event-stream")
                .header(header::CONTENT_LENGTH, 1)
                .body(Body::from_stream(stream))
                .unwrap();
            let output = response(
                input,
                encoding,
                Method::GET,
                false,
                config("response-compression: {min-bytes: 999999}"),
            )
            .await;
            assert_eq!(output.headers()[header::CONTENT_ENCODING], encoding);
            assert!(!output.headers().contains_key(header::CONTENT_LENGTH));
            assert!(!dropped.load(Ordering::SeqCst));
            let mut body = output.into_body();
            let first = b"data: first\n\n";
            sender.send(Ok(Bytes::from_static(first))).await.unwrap();
            let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
            let mut plain = vec![0; first.len()];
            if encoding == "gzip" {
                flate2::read::GzDecoder::new(frame.as_ref())
                    .read_exact(&mut plain)
                    .unwrap();
            } else {
                zstd::stream::read::Decoder::new(frame.as_ref())
                    .unwrap()
                    .read_exact(&mut plain)
                    .unwrap();
            }
            assert_eq!(plain, first);
            // The source cannot finish, and the next event has not even been supplied yet.
            assert!(!dropped.load(Ordering::SeqCst));
            drop(body);
            assert!(dropped.load(Ordering::SeqCst));
            assert!(
                sender
                    .send(Ok(Bytes::from_static(b"data: late\n\n")))
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn compressed_stream_roundtrip_trailers_and_source_errors() {
        for encoding in ["gzip", "zstd"] {
            let mut trailers = HeaderMap::new();
            trailers.insert("x-finished", HeaderValue::from_static("yes"));
            let frames = vec![
                Ok::<_, io::Error>(Frame::data(Bytes::from_static(b"data: one\n\n"))),
                Ok(Frame::data(Bytes::from_static(b"data: two\n\n"))),
                Ok(Frame::trailers(trailers)),
            ];
            let input = Response::builder()
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::new(http_body_util::StreamBody::new(stream::iter(
                    frames,
                ))))
                .unwrap();
            let output = response(input, encoding, Method::GET, false, config("port: 8317")).await;
            let collected = output.into_body().collect().await.unwrap();
            assert_eq!(collected.trailers().unwrap()["x-finished"], "yes");
            assert_eq!(
                decoded(encoding, &collected.to_bytes()),
                b"data: one\n\ndata: two\n\n"
            );

            let input = Response::builder()
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(stream::iter([
                    Ok(Bytes::from_static(b"data: prefix\n\n")),
                    Err(io::Error::new(
                        io::ErrorKind::ConnectionReset,
                        "upstream reset",
                    )),
                ])))
                .unwrap();
            let mut body = response(input, encoding, Method::GET, false, config("port: 8317"))
                .await
                .into_body();
            assert!(body.frame().await.unwrap().is_ok());
            let error = body.frame().await.unwrap().unwrap_err();
            assert!(error.to_string().contains("upstream reset"));
            assert!(body.frame().await.is_none());
        }
        // Errors while measuring a small response must survive replay too.
        let input = Response::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from_stream(stream::iter([
                Ok(Bytes::from_static(b"{")),
                Err(io::Error::other("buffered failure")),
            ])))
            .unwrap();
        let mut body = response(input, "gzip", Method::GET, false, config("port: 8317"))
            .await
            .into_body();
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            "{"
        );
        assert!(
            body.frame()
                .await
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("buffered failure")
        );
    }

    #[tokio::test]
    async fn delayed_non_sse_frames_cross_the_compression_threshold() {
        let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes, io::Error>>(1);
        let source = stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|item| (item, receiver))
        });
        let input = Response::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from_stream(source))
            .unwrap();
        let producer = async move {
            sender.send(Ok(Bytes::from_static(b"{"))).await.unwrap();
            sender
                .send(Ok(Bytes::from(vec![b' '; 1024])))
                .await
                .unwrap();
            sender.send(Ok(Bytes::from_static(b"}"))).await.unwrap();
        };
        let consumer = async move {
            let output = response(input, "gzip", Method::GET, false, config("port: 8317")).await;
            assert_eq!(output.headers()[header::CONTENT_ENCODING], "gzip");
            let bytes = output.into_body().collect().await.unwrap().to_bytes();
            let mut decoded = Vec::new();
            std::io::Read::read_to_end(
                &mut flate2::read::GzDecoder::new(bytes.as_ref()),
                &mut decoded,
            )
            .unwrap();
            assert_eq!(decoded, [b"{".as_slice(), &vec![b' '; 1024], b"}"].concat());
        };
        tokio::join!(producer, consumer);
    }

    #[tokio::test]
    async fn trailers_do_not_turn_source_eof_into_cancellation() {
        let eof = Arc::new(AtomicBool::new(false));
        let observed = eof.clone();
        let source = stream::unfold((0, observed), |(index, eof)| async move {
            let frame = match index {
                0 => Frame::data(Bytes::from_static(b"data: done\n\n")),
                1 => Frame::trailers(HeaderMap::new()),
                _ => {
                    eof.store(true, Ordering::SeqCst);
                    return None;
                }
            };
            Some((Ok::<_, io::Error>(frame), (index + 1, eof)))
        });
        let input = Response::builder()
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(Body::new(http_body_util::StreamBody::new(source)))
            .unwrap();
        let mut output = response(input, "gzip", Method::GET, false, config("port: 8317"))
            .await
            .into_body();
        while let Some(frame) = output.frame().await {
            if frame.unwrap().is_trailers() {
                break;
            }
        }
        drop(output);
        assert!(eof.load(Ordering::SeqCst));
    }
}
