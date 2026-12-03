use axum::body::{Body, to_bytes};
use bytes::Bytes;
use http::HeaderMap;
use std::io::{self, Read};

#[derive(Debug, thiserror::Error)]
pub enum RequestBodyError {
    #[error("http: request body too large")]
    TooLarge,
    #[error("{0}")]
    Decode(String),
    #[error("{0}")]
    Read(#[from] axum::Error),
}

pub async fn read_request_body(
    body: Body,
    headers: &mut HeaderMap,
    max_bytes: usize,
) -> Result<Bytes, RequestBodyError> {
    let raw = to_bytes(
        body,
        if max_bytes == 0 {
            usize::MAX
        } else {
            max_bytes
        },
    )
    .await
    .map_err(|e| {
        use std::error::Error;
        if e.source()
            .is_some_and(|s| s.is::<http_body_util::LengthLimitError>())
        {
            RequestBodyError::TooLarge
        } else {
            RequestBodyError::Read(e)
        }
    })?;
    let encoding = headers
        .get("content-encoding")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim();
    if encoding.is_empty() || encoding.eq_ignore_ascii_case("identity") {
        return Ok(raw);
    }
    match decode_body(&raw, encoding, max_bytes) {
        Ok(decoded) => {
            headers.remove("content-encoding");
            Ok(Bytes::from(decoded))
        }
        Err(RequestBodyError::TooLarge) => Err(RequestBodyError::TooLarge),
        Err(_) if serde_json::from_slice::<serde_json::Value>(&raw).is_ok() => Ok(raw),
        Err(error) => Err(error),
    }
}

pub fn decode_body(
    raw: &[u8],
    encoding: &str,
    max_bytes: usize,
) -> Result<Vec<u8>, RequestBodyError> {
    let mut body = std::borrow::Cow::Borrowed(raw);
    for encoding in encoding.rsplit(',').map(|s| s.trim().to_ascii_lowercase()) {
        let reader: Box<dyn Read + '_> = match encoding.as_str() {
            "" | "identity" => continue,
            "gzip" | "x-gzip" => Box::new(flate2::read::MultiGzDecoder::new(body.as_ref())),
            "zstd" => Box::new(
                zstd::stream::read::Decoder::new(body.as_ref()).map_err(|e| {
                    RequestBodyError::Decode(format!("failed to create zstd request decoder: {e}"))
                })?,
            ),
            _ => {
                return Err(RequestBodyError::Decode(format!(
                    "unsupported request content encoding: {encoding}"
                )));
            }
        };
        let mut decoded = Vec::new();
        let result = if max_bytes == 0 {
            reader.take(u64::MAX).read_to_end(&mut decoded)
        } else {
            reader
                .take((max_bytes as u64).saturating_add(1))
                .read_to_end(&mut decoded)
        };
        result.map_err(|e: io::Error| {
            RequestBodyError::Decode(format!("failed to decode {encoding} request body: {e}"))
        })?;
        if max_bytes != 0 && decoded.len() > max_bytes {
            return Err(RequestBodyError::TooLarge);
        }
        body = std::borrow::Cow::Owned(decoded);
    }
    Ok(body.into_owned())
}
