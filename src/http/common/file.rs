// File responses port Go 1.26.10 net/http/fs.go and sniff.go.
// Copyright 2009 The Go Authors. All rights reserved.
//
// Redistribution and use in source and binary forms, with or without
// modification, are permitted provided that the following conditions are met:
// * Redistributions of source code must retain the above copyright notice,
//   this list of conditions and the following disclaimer.
// * Redistributions in binary form must reproduce the above copyright notice,
//   this list of conditions and the following disclaimer in the documentation
//   and/or other materials provided with the distribution.
// * Neither the name of Google LLC nor the names of its contributors may be
//   used to endorse or promote products derived from this software without
//   specific prior written permission.
//
// THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
// AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
// IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
// ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
// LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
// CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
// SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
// INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
// CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
// ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
// POSSIBILITY OF SUCH DAMAGE.
use axum::{body::Body, response::Response};
use bytes::{Bytes, BytesMut};
use futures_util::stream;
use http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header};
use std::{collections::VecDeque, io, path::Path, time::UNIX_EPOCH};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt},
};

pub(crate) async fn serve_file(request: Request<Body>, path: &Path) -> Response {
    let path_bytes = request.uri().path().as_bytes();
    let decoded = if path_bytes.contains(&b'%') {
        let mut decoded = Vec::with_capacity(path_bytes.len());
        let mut index = 0;
        while index < path_bytes.len() {
            if path_bytes[index] == b'%'
                && let Some(high) = path_bytes
                    .get(index + 1)
                    .and_then(|b| (*b as char).to_digit(16))
                && let Some(low) = path_bytes
                    .get(index + 2)
                    .and_then(|b| (*b as char).to_digit(16))
            {
                decoded.push((high * 16 + low) as u8);
                index += 3;
            } else {
                decoded.push(path_bytes[index]);
                index += 1;
            }
        }
        std::borrow::Cow::Owned(decoded)
    } else {
        std::borrow::Cow::Borrowed(path_bytes)
    };
    if decoded
        .split(|b| matches!(b, b'/' | b'\\'))
        .any(|part| part == b"..")
    {
        return file_error(
            StatusCode::BAD_REQUEST,
            "invalid URL path",
            request.method(),
        );
    }
    if decoded.ends_with(b"/index.html") {
        let location = request
            .uri()
            .query()
            .map_or_else(|| "./".to_owned(), |q| format!("./?{q}"));
        return Response::builder()
            .status(StatusCode::MOVED_PERMANENTLY)
            .header(header::LOCATION, location)
            .body(Body::empty())
            .unwrap();
    }
    let mut file = match File::open(path).await {
        Ok(file) => file,
        Err(error) => return open_error(error, request.method()),
    };
    let metadata = match file.metadata().await {
        Ok(metadata) => metadata,
        Err(error) => return open_error(error, request.method()),
    };
    let modified = metadata.modified().ok().and_then(|time| {
        time.duration_since(UNIX_EPOCH)
            .ok()
            .map(|d| d.as_secs() as i64)
    });
    let mut response = Response::new(Body::empty());
    if let Some(modified) = modified.filter(|t| *t != 0)
        && let Some(date) = chrono::DateTime::from_timestamp(modified, 0)
    {
        response.headers_mut().insert(
            header::LAST_MODIFIED,
            HeaderValue::from_str(&date.format("%a, %d %b %Y %H:%M:%S GMT").to_string()).unwrap(),
        );
    }
    if let Some(status) = precondition(&request, modified) {
        *response.status_mut() = status;
        return response;
    }
    let content_type = match path.extension().and_then(|ext| ext.to_str()) {
        Some("html" | "htm") => "text/html; charset=utf-8",
        Some("txt") => "text/plain; charset=utf-8",
        _ => {
            let mut sample = [0; 512];
            let mut count = 0;
            while count < sample.len() {
                match file.read(&mut sample[count..]).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => count += n,
                }
            }
            if file.seek(io::SeekFrom::Start(0)).await.is_err() {
                return file_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "seeker can't seek",
                    request.method(),
                );
            }
            sniff(&sample[..count])
        }
    };
    let size = metadata.len();
    let mut range = value(request.headers(), header::RANGE);
    if matches!(*request.method(), Method::GET | Method::HEAD) {
        let if_range = value(request.headers(), header::IF_RANGE);
        if !if_range.is_empty() && date(if_range).zip(modified).is_none_or(|(a, b)| a != b) {
            range = "";
        }
    }
    let ranges = match parse_ranges(range, size) {
        Ok(ranges) => ranges,
        Err("invalid range: failed to overlap") if size == 0 => Vec::new(),
        Err(message) => {
            let mut response =
                file_error(StatusCode::RANGE_NOT_SATISFIABLE, message, request.method());
            if message == "invalid range: failed to overlap" {
                response.headers_mut().insert(
                    header::CONTENT_RANGE,
                    HeaderValue::from_str(&format!("bytes */{size}")).unwrap(),
                );
            }
            return response;
        }
    };
    let mut segments = VecDeque::new();
    let mut length = size;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    if ranges.len() == 1 {
        let (start, count) = ranges[0];
        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
        response.headers_mut().insert(
            header::CONTENT_RANGE,
            HeaderValue::from_str(&content_range(start, count, size)).unwrap(),
        );
        length = count;
        segments.push_back(Segment::File {
            start,
            remaining: count,
            seek: true,
        });
    } else if ranges.len() > 1 {
        let mut random = [0; 30];
        if getrandom::fill(&mut random).is_err() {
            return file_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "500 Internal Server Error",
                request.method(),
            );
        }
        let boundary: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_str(&format!("multipart/byteranges; boundary={boundary}")).unwrap(),
        );
        length = 0;
        for (index, (start, count)) in ranges.into_iter().enumerate() {
            let prefix = if index == 0 { "" } else { "\r\n" };
            let part = Bytes::from(format!(
                "{prefix}--{boundary}\r\nContent-Range: {}\r\nContent-Type: {content_type}\r\n\r\n",
                content_range(start, count, size)
            ));
            length += part.len() as u64 + count;
            segments.push_back(Segment::Bytes(part));
            segments.push_back(Segment::File {
                start,
                remaining: count,
                seek: true,
            });
        }
        let end = Bytes::from(format!("\r\n--{boundary}--\r\n"));
        length += end.len() as u64;
        segments.push_back(Segment::Bytes(end));
    } else {
        segments.push_back(Segment::File {
            start: 0,
            remaining: size,
            seek: false,
        });
    }
    response
        .headers_mut()
        .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&length.to_string()).unwrap(),
    );
    if request.method() != Method::HEAD {
        // One handle is retained by the consumer, including across multipart seeks and atomic replacement.
        *response.body_mut() = Body::from_stream(stream::try_unfold(
            (file, segments),
            |(mut file, mut segments)| async move {
                while let Some(segment) = segments.pop_front() {
                    match segment {
                        Segment::Bytes(bytes) => return Ok(Some((bytes, (file, segments)))),
                        Segment::File {
                            start,
                            mut remaining,
                            seek,
                        } => {
                            if seek {
                                file.seek(io::SeekFrom::Start(start)).await?;
                            }
                            if remaining == 0 {
                                continue;
                            }
                            let mut buffer =
                                BytesMut::with_capacity(remaining.min(32 * 1024) as usize);
                            let read = (&mut file).take(remaining).read_buf(&mut buffer).await?;
                            if read == 0 {
                                return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
                            }
                            remaining -= read as u64;
                            if remaining != 0 {
                                segments.push_front(Segment::File {
                                    start: 0,
                                    remaining,
                                    seek: false,
                                });
                            }
                            return Ok(Some((buffer.freeze(), (file, segments))));
                        }
                    }
                }
                Ok::<_, io::Error>(None)
            },
        ));
    }
    response
}

enum Segment {
    Bytes(Bytes),
    File {
        start: u64,
        remaining: u64,
        seek: bool,
    },
}

fn open_error(error: io::Error, method: &Method) -> Response {
    let (status, message) = match error.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => {
            (StatusCode::NOT_FOUND, "404 page not found")
        }
        io::ErrorKind::PermissionDenied => (StatusCode::FORBIDDEN, "403 Forbidden"),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "500 Internal Server Error",
        ),
    };
    file_error(status, message, method)
}

fn file_error(status: StatusCode, message: &str, method: &Method) -> Response {
    let text = format!("{message}\n");
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header("x-content-type-options", "nosniff")
        .header(header::CONTENT_LENGTH, text.len())
        .body(if method == Method::HEAD {
            Body::empty()
        } else {
            Body::from(text)
        })
        .unwrap()
}

fn value(headers: &HeaderMap, name: header::HeaderName) -> &str {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

fn date(value: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc2822(value)
        .ok()
        .map(|d| d.timestamp())
        .or_else(|| {
            [
                "%A, %d-%b-%y %H:%M:%S GMT",
                "%A, %d-%b-%y %H:%M:%S UTC",
                "%a %b %e %H:%M:%S %Y",
            ]
            .iter()
            .find_map(|format| {
                chrono::NaiveDateTime::parse_from_str(value, format)
                    .ok()
                    .map(|d| d.and_utc().timestamp())
            })
        })
}

fn precondition(request: &Request<Body>, modified: Option<i64>) -> Option<StatusCode> {
    let headers = request.headers();
    let if_match = value(headers, header::IF_MATCH);
    if !if_match.is_empty() {
        if !etag_star(if_match) {
            return Some(StatusCode::PRECONDITION_FAILED);
        }
    } else if let Some((date, modified)) =
        date(value(headers, header::IF_UNMODIFIED_SINCE)).zip(modified.filter(|t| *t != 0))
        && modified > date
    {
        return Some(StatusCode::PRECONDITION_FAILED);
    }
    let cache_method = matches!(*request.method(), Method::GET | Method::HEAD);
    let if_none = value(headers, header::IF_NONE_MATCH);
    if !if_none.is_empty() {
        if etag_star(if_none) {
            return Some(if cache_method {
                StatusCode::NOT_MODIFIED
            } else {
                StatusCode::PRECONDITION_FAILED
            });
        }
    } else if cache_method
        && let Some((date, modified)) =
            date(value(headers, header::IF_MODIFIED_SINCE)).zip(modified.filter(|t| *t != 0))
        && modified <= date
    {
        return Some(StatusCode::NOT_MODIFIED);
    }
    None
}

// ServeFile does not generate an ETag; only the wildcard can match an existing file.
fn etag_star(mut value: &str) -> bool {
    loop {
        value = value.trim_matches([' ', '\t', '\r', '\n']);
        if let Some(rest) = value.strip_prefix(',') {
            value = rest;
            continue;
        }
        if value.starts_with('*') {
            return true;
        }
        let tag = value.strip_prefix("W/").unwrap_or(value);
        let Some(tag) = tag.strip_prefix('"') else {
            return false;
        };
        let Some(end) = tag
            .bytes()
            .position(|b| b == b'"' || !(b == 0x21 || (0x23..=0x7e).contains(&b) || b >= 0x80))
        else {
            return false;
        };
        if tag.as_bytes()[end] != b'"' {
            return false;
        }
        value = &tag[end + 1..];
    }
}

fn content_range(start: u64, count: u64, size: u64) -> String {
    format!(
        "bytes {start}-{}/{size}",
        i128::from(start) + i128::from(count) - 1
    )
}

fn parse_ranges(value: &str, size: u64) -> Result<Vec<(u64, u64)>, &'static str> {
    if value.is_empty() {
        return Ok(Vec::new());
    }
    let Some(value) = value.strip_prefix("bytes=") else {
        return Err("invalid range");
    };
    if value.bytes().filter(|b| *b == b',').count() >= 200 {
        return Ok(Vec::new());
    }
    let mut ranges = Vec::new();
    let mut no_overlap = false;
    for range in value.split(',').map(str::trim).filter(|r| !r.is_empty()) {
        let Some((start, end)) = range.split_once('-') else {
            return Err("invalid range");
        };
        let (start, end) = (start.trim(), end.trim());
        let number = |value: &str| {
            value
                .parse::<i64>()
                .ok()
                .filter(|n| *n >= 0)
                .map(|n| n as u64)
                .ok_or("invalid range")
        };
        let (start, count) = if start.is_empty() {
            if end.starts_with('-') {
                return Err("invalid range");
            }
            let count = number(end)?.min(size);
            (size - count, count)
        } else {
            let start = number(start)?;
            if start >= size {
                no_overlap = true;
                continue;
            }
            let end = if end.is_empty() {
                size - 1
            } else {
                number(end)?.min(size - 1)
            };
            if start > end {
                return Err("invalid range");
            }
            (start, end - start + 1)
        };
        ranges.push((start, count));
    }
    if no_overlap && ranges.is_empty() {
        return Err("invalid range: failed to overlap");
    }
    if ranges.iter().map(|(_, n)| u128::from(*n)).sum::<u128>() > u128::from(size) {
        ranges.clear();
    }
    Ok(ranges)
}

fn sniff(data: &[u8]) -> &'static str {
    let trimmed = &data[data
        .iter()
        .position(|b| !matches!(b, b'\t' | b'\n' | 12 | b'\r' | b' '))
        .unwrap_or(data.len())..];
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
        if trimmed.len() > tag.len()
            && trimmed[..tag.len()].eq_ignore_ascii_case(tag.as_bytes())
            && matches!(trimmed[tag.len()], b' ' | b'>')
        {
            return "text/html; charset=utf-8";
        }
    }
    if trimmed.starts_with(b"<?xml") {
        return "text/xml; charset=utf-8";
    }
    if data.starts_with(b"%PDF-") {
        return "application/pdf";
    }
    if data.starts_with(b"%!PS-Adobe-") {
        return "application/postscript";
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
    let signatures: &[(&[u8], &str)] = &[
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
    ];
    if data.len() >= 14 && data.starts_with(b"RIFF") && &data[8..14] == b"WEBPVP" {
        return "image/webp";
    }
    for (signature, mime) in signatures {
        if data.starts_with(signature) {
            return mime;
        }
    }
    if data.len() >= 12 {
        if data.starts_with(b"FORM") && &data[8..12] == b"AIFF" {
            return "audio/aiff";
        }
        if data.starts_with(b"RIFF") {
            if &data[8..12] == b"AVI " {
                return "video/avi";
            }
            if &data[8..12] == b"WAVE" {
                return "audio/wave";
            }
        }
        let size = u32::from_be_bytes(data[..4].try_into().unwrap()) as usize;
        if size >= 8
            && size <= data.len()
            && size % 4 == 0
            && &data[4..8] == b"ftyp"
            && (8..size)
                .step_by(4)
                .any(|i| i != 12 && &data[i..i + 3] == b"mp4")
        {
            return "video/mp4";
        }
    }
    if data.starts_with(b"\x1a\x45\xdf\xa3") {
        return "video/webm";
    }
    if data.len() >= 36 && &data[34..36] == b"LP" {
        return "application/vnd.ms-fontobject";
    }
    for (signature, mime) in [
        (&b"\0\x01\0\0"[..], "font/ttf"),
        (&b"OTTO"[..], "font/otf"),
        (&b"ttcf"[..], "font/collection"),
        (&b"wOFF"[..], "font/woff"),
        (&b"wOF2"[..], "font/woff2"),
        (&b"\x1f\x8b\x08"[..], "application/x-gzip"),
        (&b"PK\x03\x04"[..], "application/zip"),
        (&b"Rar!\x1a\x07\0"[..], "application/x-rar-compressed"),
        (&b"Rar!\x1a\x07\x01\0"[..], "application/x-rar-compressed"),
        (&b"\0asm"[..], "application/wasm"),
    ] {
        if data.starts_with(signature) {
            return mime;
        }
    }
    if trimmed
        .iter()
        .any(|b| matches!(b, 0..=8 | 11 | 14..=26 | 28..=31))
    {
        "application/octet-stream"
    } else {
        "text/plain; charset=utf-8"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use serde::Deserialize;
    use std::collections::BTreeMap;
    use tokio::io::AsyncWriteExt;

    #[derive(Deserialize)]
    struct Oracle {
        mtime_unix: u64,
        cases: Vec<Case>,
    }
    #[derive(Deserialize)]
    struct Case {
        name: String,
        method: String,
        file: String,
        headers: Option<BTreeMap<String, String>>,
        status: u16,
        response_headers: BTreeMap<String, String>,
        body: String,
    }

    #[tokio::test]
    async fn native_http_matches_go_file_consumers() {
        let oracle: Oracle = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/file_response.json"
        ))
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        for name in ["plain.log", "management.html", "empty.log"] {
            let file = std::fs::File::create(dir.path().join(name)).unwrap();
            if name != "empty.log" {
                use std::io::Write;
                (&file).write_all(b"abcdef").unwrap();
            }
            file.set_times(
                std::fs::FileTimes::new()
                    .set_modified(UNIX_EPOCH + std::time::Duration::from_secs(oracle.mtime_unix)),
            )
            .unwrap();
        }
        let root = dir.path().to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = axum::Router::new().fallback(move |request: Request<Body>| {
            let path = root.join(request.uri().path().trim_start_matches('/'));
            async move { serve_file(request, &path).await }
        });
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        for case in oracle.cases {
            let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
            let mut request = format!(
                "{} /{} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n",
                case.method, case.file
            );
            for (name, value) in case.headers.unwrap_or_default() {
                request.push_str(&format!("{name}: {value}\r\n"));
            }
            request.push_str("\r\n");
            socket.write_all(request.as_bytes()).await.unwrap();
            let mut response = Vec::new();
            socket.read_to_end(&mut response).await.unwrap();
            let response = String::from_utf8(response).unwrap();
            let (head, body) = response.split_once("\r\n\r\n").unwrap();
            assert_eq!(
                head.split_whitespace()
                    .nth(1)
                    .unwrap()
                    .parse::<u16>()
                    .unwrap(),
                case.status,
                "{}",
                case.name
            );
            let mut headers: BTreeMap<_, _> = head
                .split("\r\n")
                .skip(1)
                .map(|line| {
                    let (name, value) = line.split_once(": ").unwrap();
                    (name.to_ascii_lowercase(), value.to_owned())
                })
                .collect();
            headers.remove("date");
            headers.remove("connection");
            let mut body = body.to_owned();
            if let Some(content_type) = headers.get_mut("content-type")
                && let Some(boundary) = content_type.strip_prefix("multipart/byteranges; boundary=")
            {
                body = body.replace(boundary, "BOUNDARY");
                *content_type = "multipart/byteranges; boundary=BOUNDARY".to_owned();
            }
            assert_eq!(headers, case.response_headers, "{}", case.name);
            assert_eq!(body, case.body, "{}", case.name);
        }
        server.abort();
        let _ = server.await;
    }

    #[cfg(unix)]
    fn handles_to(metadata: &std::fs::Metadata) -> usize {
        use std::os::unix::fs::MetadataExt;
        let directory = if cfg!(target_os = "linux") {
            "/proc/self/fd"
        } else {
            "/dev/fd"
        };
        std::fs::read_dir(directory)
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|entry| std::fs::File::open(entry.path()).ok()?.metadata().ok())
            .filter(|entry| entry.dev() == metadata.dev() && entry.ino() == metadata.ino())
            .count()
    }

    #[tokio::test]
    async fn multipart_snapshot_and_consumer_drop_close_the_one_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot.log");
        std::fs::write(&path, b"abcdef").unwrap();
        let metadata = std::fs::metadata(&path).unwrap();
        let response = serve_file(
            Request::builder()
                .header("range", "bytes=0-0,4-5")
                .body(Body::empty())
                .unwrap(),
            &path,
        )
        .await;
        #[cfg(unix)]
        assert_eq!(handles_to(&metadata), 1);
        let length: usize = response.headers()[header::CONTENT_LENGTH]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let mut stream = response.into_body().into_data_stream();
        let mut body = stream.next().await.unwrap().unwrap().to_vec();
        let replacement = dir.path().join("replacement");
        std::fs::write(&replacement, b"UVWXYZ").unwrap();
        std::fs::rename(replacement, &path).unwrap();
        while let Some(chunk) = stream.next().await {
            body.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(body.len(), length);
        let text = String::from_utf8(body).unwrap();
        assert!(text.contains("\r\n\r\na\r\n--"));
        assert!(text.contains("\r\n\r\nef\r\n--"));
        #[cfg(unix)]
        assert_eq!(handles_to(&metadata), 0);

        let large = std::fs::File::create(&path).unwrap();
        large.set_len(8 << 20).unwrap();
        drop(large);
        let metadata = std::fs::metadata(&path).unwrap();
        let response = serve_file(Request::new(Body::empty()), &path).await;
        let mut stream = response.into_body().into_data_stream();
        let first = stream.next().await.unwrap().unwrap();
        assert!(first.len() <= 32 * 1024);
        drop(stream);
        #[cfg(unix)]
        assert_eq!(handles_to(&metadata), 0);

        let response = serve_file(Request::new(Body::empty()), &path).await;
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(0)
            .unwrap();
        let mut stream = response.into_body().into_data_stream();
        assert!(stream.next().await.unwrap().is_err());
        assert!(stream.next().await.is_none());
        #[cfg(unix)]
        assert_eq!(handles_to(&metadata), 0);
    }
}
