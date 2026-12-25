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

pub(crate) fn handler_decodes_body(method: &http::Method, path: &str, headers: &HeaderMap) -> bool {
    if method != http::Method::POST {
        return false;
    }
    match path {
        "/v1/chat/completions"
        | "/v1/completions"
        | "/v1/responses"
        | "/v1/responses/compact"
        | "/backend-api/codex/responses"
        | "/backend-api/codex/responses/compact"
        | "/v1/messages"
        | "/v1/messages/count_tokens"
        | "/v1/images/generations"
        | "/v1/audio/speech"
        | "/v1/tts"
        | "/v1/videos"
        | "/v1/videos/generations"
        | "/v1/videos/edits"
        | "/v1/videos/extensions" => true,
        "/v1/images/edits" => headers
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase()
            .starts_with("application/json"),
        "/openai/v1/videos" => {
            let content_type = headers
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .split([' ', ';'])
                .next()
                .unwrap_or("")
                .trim();
            !content_type.eq_ignore_ascii_case("multipart/form-data")
                && !content_type.eq_ignore_ascii_case("application/x-www-form-urlencoded")
        }
        _ => false,
    }
}

pub(crate) fn auth_body_limit(configured: usize, path: &str) -> usize {
    let limit = if matches!(path, "/v1/audio/speech" | "/v1/tts") {
        1 << 20
    } else {
        64 << 20
    };
    if configured == 0 {
        limit
    } else {
        limit.min(configured)
    }
}

pub(crate) fn decode_auth_body(
    raw: &[u8],
    encoding: &str,
    limit: usize,
) -> Result<Vec<u8>, RequestBodyError> {
    if encoding.split(',').count() > 2 {
        return Err(RequestBodyError::Decode(
            "too many request content encodings".into(),
        ));
    }
    decode_body_inner(raw, encoding, limit, true)
}

pub fn decode_body(
    raw: &[u8],
    encoding: &str,
    max_bytes: usize,
) -> Result<Vec<u8>, RequestBodyError> {
    decode_body_inner(raw, encoding, max_bytes, false)
}

fn decode_body_inner(
    raw: &[u8],
    encoding: &str,
    max_bytes: usize,
    auth: bool,
) -> Result<Vec<u8>, RequestBodyError> {
    let mut body = std::borrow::Cow::Borrowed(raw);
    for encoding in encoding.rsplit(',').map(|s| s.trim().to_ascii_lowercase()) {
        let reader: Box<dyn Read + '_> = match encoding.as_str() {
            "" | "identity" => continue,
            "gzip" | "x-gzip" => Box::new(flate2::read::MultiGzDecoder::new(body.as_ref())),
            "zstd" => {
                let mut decoder =
                    zstd::stream::read::Decoder::new(body.as_ref()).map_err(|error| {
                        RequestBodyError::Decode(format!(
                            "failed to create zstd request decoder: {error}"
                        ))
                    })?;
                if auth {
                    decoder
                        .window_log_max(23)
                        .map_err(|error| RequestBodyError::Decode(error.to_string()))?;
                }
                Box::new(decoder)
            }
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
        result.map_err(|error: io::Error| {
            if auth
                && encoding == "zstd"
                && error.to_string() == "Frame requires too much memory for decoding"
            {
                RequestBodyError::TooLarge
            } else {
                RequestBodyError::Decode(format!(
                    "failed to decode {encoding} request body: {error}"
                ))
            }
        })?;
        if max_bytes != 0 && decoded.len() > max_bytes {
            return Err(RequestBodyError::TooLarge);
        }
        body = std::borrow::Cow::Owned(decoded);
    }
    Ok(body.into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn auth_decoding_accepts_bounded_layers_and_enforces_resource_caps() {
        assert_eq!(auth_body_limit(0, "/v1/chat/completions"), 64 << 20);
        assert_eq!(auth_body_limit(128 << 20, "/v1/chat/completions"), 64 << 20);
        assert_eq!(auth_body_limit(0, "/v1/audio/speech"), 1 << 20);
        assert_eq!(auth_body_limit(2 << 20, "/v1/tts"), 1 << 20);
        assert_eq!(auth_body_limit(17, "/v1/tts"), 17);
        let raw = b"bounded decoded body";
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(raw).unwrap();
        let gzip = gzip.finish().unwrap();
        let layered = zstd::stream::encode_all(gzip.as_slice(), 1).unwrap();
        assert_eq!(decode_auth_body(&layered, "gzip, zstd", 128).unwrap(), raw);
        assert_eq!(decode_auth_body(&gzip, "gzip", raw.len()).unwrap(), raw);
        assert!(matches!(
            decode_auth_body(&gzip, "gzip", raw.len() - 1),
            Err(RequestBodyError::TooLarge)
        ));
        assert!(matches!(
            decode_auth_body(&layered, "identity, gzip, zstd", 128),
            Err(RequestBodyError::Decode(_))
        ));
        let window_8_mib = [0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x68, 0x01, 0x00, 0x00];
        assert_eq!(decode_auth_body(&window_8_mib, "zstd", 128).unwrap(), b"");
        let window_16_mib = [0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x70, 0x01, 0x00, 0x00];
        assert!(matches!(
            decode_auth_body(&window_16_mib, "zstd", 128),
            Err(RequestBodyError::TooLarge)
        ));
    }
}
