use super::{
    UpstreamRequest,
    capture::{Body, Snapshot},
};
use chrono::{DateTime, SecondsFormat, Utc};
use http::HeaderMap;
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
};

pub(crate) fn timestamp(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}
pub(crate) fn header_values(headers: &HeaderMap) -> BTreeMap<String, Vec<String>> {
    let mut values = BTreeMap::<String, Vec<String>>::new();
    for (key, value) in headers {
        values
            .entry(canonical_header(key.as_str()))
            .or_default()
            .push(String::from_utf8_lossy(value.as_bytes()).into_owned());
    }
    values
}
fn canonical_header(key: &str) -> String {
    key.split('-')
        .map(|part| {
            let mut s = part.to_ascii_lowercase();
            if !s.is_empty() {
                s[..1].make_ascii_uppercase();
            }
            s
        })
        .collect::<Vec<_>>()
        .join("-")
}
pub(crate) fn bounded_headers(
    headers: &HeaderMap,
    budget: usize,
    entries: usize,
) -> (Vec<(String, String)>, usize, bool) {
    let values = header_values(headers);
    let mut output = Vec::new();
    let mut used = 0;
    let mut truncated = false;
    'outer: for (key, values) in values {
        for value in values {
            if output.len() >= entries || key.len() >= budget.saturating_sub(used) {
                truncated = true;
                break 'outer;
            }
            let value = super::mask_header(&key, &value);
            let remaining = budget - used - key.len();
            let mut end = value.len().min(remaining);
            while !value.is_char_boundary(end) {
                end -= 1;
            }
            used += key.len() + end;
            let cut = end < value.len();
            output.push((key.clone(), value[..end].to_owned()));
            if cut {
                truncated = true;
                break 'outer;
            }
        }
    }
    (output, used, truncated)
}
pub(crate) fn write_header_pairs(out: &mut String, headers: &[(String, String)], truncated: bool) {
    if headers.is_empty() && !truncated {
        out.push_str("<none>\n");
    }
    for (key, value) in headers {
        out.push_str(key);
        out.push(':');
        if !value.is_empty() {
            out.push(' ');
            out.push_str(value);
        }
        out.push('\n');
    }
    if truncated {
        out.push_str("[API RESPONSE HEADERS TRUNCATED]\n");
    }
}
pub(crate) fn request_intro(
    index: usize,
    info: &UpstreamRequest<'_>,
    websocket: bool,
    time: DateTime<Utc>,
) -> String {
    let mut out = if websocket {
        format!(
            "Timestamp: {}\nEvent: api.websocket.request\n",
            timestamp(time)
        )
    } else {
        format!(
            "=== API REQUEST {index} ===\nTimestamp: {}\n",
            timestamp(time)
        )
    };
    if !info.url.is_empty() {
        out.push_str(&format!("Upstream URL: {}\n", info.url));
    } else if !websocket {
        out.push_str("Upstream URL: <unknown>\n");
    }
    if !websocket && !info.method.is_empty() {
        out.push_str(&format!("HTTP Method: {}\n", info.method));
    }
    let mut auth = Vec::new();
    for (key, value) in [
        ("provider", info.provider),
        ("auth_id", info.auth_id),
        ("label", info.auth_label),
    ] {
        if !value.trim().is_empty() {
            auth.push(format!("{key}={}", value.trim()));
        }
    }
    let kind = info.auth_type.trim().to_lowercase();
    let value = info.auth_value.trim();
    if !kind.is_empty() {
        auth.push(if kind == "oauth" || value.is_empty() {
            format!("type={kind}")
        } else {
            format!(
                "type={kind} value={}",
                if kind == "api_key" {
                    super::hide_api_key(value)
                } else {
                    value.to_owned()
                }
            )
        });
    }
    if !auth.is_empty() {
        out.push_str(&format!("Auth: {}\n", auth.join(", ")));
    }
    out.push_str(if websocket {
        "Headers:\n"
    } else {
        "\nHeaders:\n"
    });
    let (headers, _, _) = bounded_headers(info.headers, usize::MAX, usize::MAX);
    write_header_pairs(&mut out, &headers, false);
    out.push_str("\nBody:\n");
    out
}
fn spacing(out: &mut dyn Write, trailing: usize) -> io::Result<()> {
    for _ in trailing..3 {
        out.write_all(b"\n")?;
    }
    Ok(())
}
fn body_section(out: &mut dyn Write, title: &str, body: &Body) -> io::Result<()> {
    if body.len == 0 {
        return Ok(());
    }
    writeln!(out, "=== {title} ===")?;
    body.copy(out)?;
    spacing(out, body.trailing)
}
fn response_headers(
    out: &mut dyn Write,
    headers: &HeaderMap,
    masked: bool,
    empty_marker: bool,
) -> io::Result<()> {
    if empty_marker && headers.is_empty() {
        out.write_all(b"<none>\n")?;
    }
    for (key, values) in header_values(headers) {
        for value in values {
            writeln!(
                out,
                "{key}: {}",
                if masked {
                    super::mask_header(&key, &value)
                } else {
                    value
                }
            )?;
        }
    }
    Ok(())
}

pub(crate) fn write_log(out: &mut dyn Write, state: &Snapshot) -> io::Result<()> {
    let mut redacting = RedactingWriter {
        output: out,
        secrets: &state.redactions,
        pending: Vec::new(),
    };
    write_log_inner(&mut redacting, state)?;
    redacting.finish()
}
fn write_log_inner(out: &mut dyn Write, state: &Snapshot) -> io::Result<()> {
    let websocket = state.downstream_ws.len > 0;
    let downstream = websocket
        || state
            .info
            .headers
            .get("upgrade")
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"));
    let http = state.attempts.iter().any(|a| !a.websocket);
    let ws = state.upstream_ws.len > 0;
    writeln!(
        out,
        "=== REQUEST INFO ===\nVersion: {}\nURL: {}\nMethod: {}\nDownstream Transport: {}",
        state.config.version,
        state.info.url,
        state.info.method,
        if downstream { "websocket" } else { "http" }
    )?;
    if http || ws {
        writeln!(
            out,
            "Upstream Transport: {}",
            match (http, ws) {
                (true, true) => "websocket+http",
                (false, true) => "websocket",
                _ => "http",
            }
        )?;
    }
    writeln!(
        out,
        "Timestamp: {}\n\n\n=== HEADERS ===",
        timestamp(state.info.timestamp)
    )?;
    response_headers(out, &state.info.headers, true, false)?;
    spacing(out, 1)?;
    if !websocket {
        out.write_all(b"=== REQUEST BODY ===\n")?;
        let encoding = state
            .info
            .headers
            .get("content-encoding")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if encoding.is_empty() || encoding.eq_ignore_ascii_case("identity") {
            state.request.copy(out)?;
            if state.request.truncated
                || !state.request_complete
                    && state
                        .info
                        .content_length
                        .is_none_or(|length| state.request_read < length)
            {
                if state.request.len > 0 && state.request.trailing == 0 {
                    out.write_all(b"\n")?;
                }
                if state.request.truncated {
                    writeln!(
                        out,
                        "[REQUEST BODY TRUNCATED: captured first {} bytes]",
                        state.request.len
                    )?;
                }
                if !state.request_complete
                    && state
                        .info
                        .content_length
                        .is_none_or(|length| state.request_read < length)
                {
                    match state.info.content_length {
                        Some(length) => write!(
                            out,
                            "[REQUEST BODY CAPTURE INCOMPLETE: consumed {} of {length} bytes]",
                            state.request_read
                        )?,
                        None => write!(
                            out,
                            "[REQUEST BODY CAPTURE INCOMPLETE: consumed {} bytes from an unknown-length body]",
                            state.request_read
                        )?,
                    }
                }
                spacing(out, 0)?;
            } else {
                spacing(
                    out,
                    if state.request.len == 0 {
                        1
                    } else {
                        state.request.trailing
                    },
                )?;
            }
        } else {
            let raw = state.request.bytes()?;
            let decoded =
                decode_request(&raw, encoding, state.info.decoded_body_limit.min(32 << 20));
            out.write_all(&decoded)?;
            let incomplete = !state.request_complete
                && state
                    .info
                    .content_length
                    .is_none_or(|length| state.request_read < length);
            if state.request.truncated || incomplete {
                if !decoded.is_empty() && !decoded.ends_with(b"\n") {
                    out.write_all(b"\n")?;
                }
                if state.request.truncated {
                    writeln!(
                        out,
                        "[REQUEST BODY TRUNCATED: captured first {} bytes]",
                        state.request.len
                    )?;
                }
                if incomplete {
                    match state.info.content_length {
                        Some(length) => write!(
                            out,
                            "[REQUEST BODY CAPTURE INCOMPLETE: consumed {} of {length} bytes]",
                            state.request_read
                        )?,
                        None => write!(
                            out,
                            "[REQUEST BODY CAPTURE INCOMPLETE: consumed {} bytes from an unknown-length body]",
                            state.request_read
                        )?,
                    }
                }
                spacing(out, 0)?;
            } else {
                spacing(
                    out,
                    if decoded.is_empty() {
                        1
                    } else {
                        decoded.iter().rev().take_while(|b| **b == b'\n').count()
                    },
                )?;
            }
        }
    }
    body_section(out, "WEBSOCKET TIMELINE", &state.downstream_ws)?;
    body_section(out, "API WEBSOCKET TIMELINE", &state.upstream_ws)?;
    let mut request_trailing = 0;
    for attempt in &state.attempts {
        if !attempt.websocket {
            attempt.request.copy(out)?;
            request_trailing = attempt.request.trailing;
        }
    }
    if http {
        spacing(out, request_trailing)?;
    }
    for (status, error) in &state.api_errors {
        writeln!(out, "=== API ERROR RESPONSE ===\nHTTP Status: {status}")?;
        out.write_all(error.as_bytes())?;
        spacing(
            out,
            if error.is_empty() {
                1
            } else {
                error
                    .as_bytes()
                    .iter()
                    .rev()
                    .take_while(|b| **b == b'\n')
                    .count()
            },
        )?;
    }
    let mut wrote_response = false;
    for (index, attempt) in state.attempts.iter().enumerate() {
        if attempt.websocket
            || (attempt.status == 0
                && !attempt.headers_recorded
                && attempt.response.len == 0
                && !attempt.response.truncated)
        {
            continue;
        }
        if wrote_response {
            out.write_all(b"\n")?;
        }
        wrote_response = true;
        writeln!(
            out,
            "=== API RESPONSE {} ===\nTimestamp: {}\n",
            index + 1,
            timestamp(attempt.timestamp.unwrap_or(state.info.timestamp))
        )?;
        if attempt.status > 0 {
            writeln!(out, "Status: {}", attempt.status)?;
        }
        if attempt.headers_recorded
            || attempt.headers_truncated
            || attempt.response.len > 0
            || attempt.response.truncated
        {
            out.write_all(b"Headers:\n")?;
            let mut headers = String::new();
            write_header_pairs(&mut headers, &attempt.headers, attempt.headers_truncated);
            out.write_all(headers.as_bytes())?;
            out.write_all(b"\n")?;
        }
        if attempt.response.len > 0 || attempt.response.truncated {
            out.write_all(b"Body:\n")?;
            attempt.response.copy(out)?;
            if attempt.response.truncated {
                if attempt.response.len > 0 && attempt.response.trailing == 0 {
                    out.write_all(b"\n")?;
                }
                writeln!(
                    out,
                    "[API RESPONSE BODY TRUNCATED: captured first {} bytes]",
                    attempt.response.len
                )?;
            } else if attempt.response.trailing == 0 {
                out.write_all(b"\n")?;
            }
        }
    }
    if wrote_response {
        if state.omitted > 0 {
            writeln!(
                out,
                "\n[API RESPONSE ATTEMPTS TRUNCATED: omitted {} additional attempt(s)]",
                state.omitted
            )?;
        }
        spacing(out, 1)?;
    }
    if websocket && state.diagnostics.is_empty() && !state.diagnostics_truncated {
        return Ok(());
    }
    out.write_all(b"=== RESPONSE ===\n")?;
    if !websocket {
        writeln!(out, "Status: {}", state.status)?;
    }
    for error in &state.diagnostics {
        writeln!(out, "Error: {error}")?;
    }
    if state.diagnostics_truncated {
        out.write_all(b"Error: [LOCAL ERRORS TRUNCATED]\n")?;
    }
    if !websocket {
        out.write_all(b"\nHeaders:\n")?;
        response_headers(out, &state.headers, false, true)?;
        out.write_all(b"\nBody:\n")?;
        let encoding = state
            .headers
            .get("content-encoding")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        if !state.streaming && ["gzip", "deflate", "br", "zstd"].contains(&encoding.as_str()) {
            let reader = state.response.reader()?;
            let mut decoded = Body::default();
            let result = (|| -> io::Result<()> {
                let mut reader = decoder(reader, &encoding)?;
                let mut buffer = [0; 32 * 1024];
                loop {
                    let n = reader.read(&mut buffer)?;
                    if n == 0 {
                        break;
                    }
                    decoded.append(&buffer[..n], &state.directory, usize::MAX)?;
                }
                Ok(())
            })();
            if let Err(error) = result {
                state.response.copy(out)?;
                write!(
                    out,
                    "\n[DECOMPRESSION ERROR: failed to decompress {encoding} data: {error}]"
                )?;
            } else {
                decoded.copy(out)?;
            }
        } else {
            state.response.copy(out)?;
        }
    }
    if !state.streaming {
        out.write_all(b"\n")?;
    }
    Ok(())
}
fn decoder<'a>(reader: Box<dyn Read + 'a>, encoding: &str) -> io::Result<Box<dyn Read + 'a>> {
    Ok(match encoding {
        "gzip" | "x-gzip" => Box::new(flate2::read::MultiGzDecoder::new(reader)),
        "deflate" => Box::new(flate2::read::DeflateDecoder::new(reader)),
        "br" => Box::new(brotli::Decompressor::new(reader, 4096)),
        "zstd" => {
            let mut decoder = zstd::stream::read::Decoder::new(reader)?;
            decoder.window_log_max(23)?;
            Box::new(decoder)
        }
        _ => reader,
    })
}
fn decode_request(raw: &[u8], encoding: &str, limit: usize) -> Vec<u8> {
    let mut current = raw.to_vec();
    for encoding in encoding
        .split(',')
        .rev()
        .map(|v| v.trim().to_ascii_lowercase())
    {
        if encoding.is_empty() || encoding == "identity" {
            continue;
        }
        if !["gzip", "x-gzip", "zstd"].contains(&encoding.as_str()) {
            return raw.to_vec();
        }
        let result = decoder(Box::new(io::Cursor::new(&current)), &encoding).and_then(|reader| {
            let mut output = Vec::new();
            reader.take((limit + 1) as u64).read_to_end(&mut output)?;
            Ok(output)
        });
        let Ok(mut output) = result else {
            return raw.to_vec();
        };
        if output.len() > limit {
            output.truncate(limit);
            if !output.ends_with(b"\n") {
                output.push(b'\n');
            }
            output.extend_from_slice(b"[DECOMPRESSED REQUEST BODY TRUNCATED]");
            return output;
        }
        current = output;
    }
    current
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logging::{
        LoggingConfig,
        capture::{RequestCapture, RequestInfo},
    };
    use flate2::{Compression, write::GzEncoder};

    fn gzip(payload: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(payload).unwrap();
        encoder.finish().unwrap()
    }

    #[test]
    fn decodes_concatenated_gzip_members() {
        let raw = [gzip(b"first "), gzip(b"second")].concat();
        assert_eq!(decode_request(&raw, "gzip", 100), b"first second");
    }

    #[test]
    fn compressed_request_log_keeps_capture_status_markers() {
        let mut headers = HeaderMap::new();
        headers.insert("content-encoding", "gzip".parse().unwrap());
        headers.insert("content-length", "99".parse().unwrap());
        let info = RequestInfo::new("/v1/test".into(), "POST".into(), headers, "id".into());
        let capture = RequestCapture::new(
            LoggingConfig {
                request_log: true,
                commercial_mode: false,
                error_logs_max_files: 1,
                logs_max_total_size_mb: 1,
                directory: std::env::temp_dir(),
                version: "test".into(),
            },
            info,
        );
        capture.append_request_chunk(&gzip(b"body")).unwrap();
        let mut state = capture.take().unwrap();
        state.request.truncated = true;
        state.request_complete = false;
        state.request_read = 5;
        let mut rendered = Vec::new();
        write_log(&mut rendered, &state).unwrap();
        let rendered = String::from_utf8(rendered).unwrap();
        assert!(rendered.contains("body\n[REQUEST BODY TRUNCATED: captured first "));
        assert!(rendered.contains("[REQUEST BODY CAPTURE INCOMPLETE: consumed 5 of 99 bytes]"));
    }
}
/// Holds only the longest explicitly registered secret across write boundaries.
struct RedactingWriter<'a> {
    output: &'a mut dyn Write,
    secrets: &'a [Vec<u8>],
    pending: Vec<u8>,
}
impl RedactingWriter<'_> {
    fn drain(&mut self, all: bool) -> io::Result<()> {
        let keep = if all {
            0
        } else {
            self.secrets
                .iter()
                .map(Vec::len)
                .max()
                .unwrap_or(1)
                .saturating_sub(1)
        };
        let mut pos = 0;
        while self.pending.len().saturating_sub(pos) > keep {
            if let Some(secret) = self
                .secrets
                .iter()
                .find(|s| self.pending[pos..].starts_with(s))
            {
                self.output.write_all(b"[REDACTED]")?;
                pos += secret.len();
            } else {
                self.output.write_all(&self.pending[pos..pos + 1])?;
                pos += 1;
            }
        }
        self.pending.drain(..pos);
        Ok(())
    }
    fn finish(&mut self) -> io::Result<()> {
        self.drain(true)
    }
}
impl Write for RedactingWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.secrets.is_empty() {
            self.output.write_all(bytes)?;
            return Ok(bytes.len());
        }
        self.pending.extend_from_slice(bytes);
        self.drain(false)?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}
