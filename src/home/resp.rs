use super::{HomeError, Result};
use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Frame {
    Simple(Bytes),
    Error(Bytes),
    Integer(i64),
    Bulk(Option<Bytes>),
    Array(Option<Vec<Frame>>),
}
impl Frame {
    pub fn bytes(self) -> Result<Option<Bytes>> {
        match self {
            Self::Bulk(value) => Ok(value),
            Self::Simple(value) => Ok(Some(value)),
            Self::Error(value) => Err(HomeError::Server(
                String::from_utf8_lossy(&value).into_owned(),
            )),
            _ => Err(HomeError::Protocol("expected string reply".into())),
        }
    }
    pub fn integer(self) -> Result<i64> {
        match self {
            Self::Integer(value) => Ok(value),
            Self::Error(value) => Err(HomeError::Server(
                String::from_utf8_lossy(&value).into_owned(),
            )),
            _ => Err(HomeError::Protocol("expected integer reply".into())),
        }
    }
}
pub fn encode_command(arguments: &[&[u8]]) -> Bytes {
    let size = arguments
        .iter()
        .map(|value| value.len() + 24)
        .sum::<usize>()
        + 24;
    let mut bytes = Vec::with_capacity(size);
    bytes.extend_from_slice(format!("*{}\r\n", arguments.len()).as_bytes());
    for value in arguments {
        bytes.extend_from_slice(format!("${}\r\n", value.len()).as_bytes());
        bytes.extend_from_slice(value);
        bytes.extend_from_slice(b"\r\n");
    }
    Bytes::from(bytes)
}
fn parse_at(
    input: &[u8],
    offset: usize,
    depth: usize,
    bulk_limit: usize,
    line_limit: usize,
) -> Result<Option<(Frame, usize)>> {
    if depth > 64 {
        return Err(HomeError::Protocol("RESP nesting limit".into()));
    }
    let Some(kind) = input.get(offset) else {
        return Ok(None);
    };
    let Some(end) = input[offset + 1..]
        .windows(2)
        .position(|window| window == b"\r\n")
        .map(|end| end + offset + 1)
    else {
        if input.len() - offset - 1 > line_limit {
            return Err(HomeError::Protocol("RESP line limit".into()));
        }
        return Ok(None);
    };
    if end - offset - 1 > line_limit {
        return Err(HomeError::Protocol("RESP line limit".into()));
    }
    let line = &input[offset + 1..end];
    let next = end + 2;
    if *kind == b'+' {
        return Ok(Some((Frame::Simple(Bytes::copy_from_slice(line)), next)));
    }
    if *kind == b'-' {
        return Ok(Some((Frame::Error(Bytes::copy_from_slice(line)), next)));
    }
    let value: i64 = std::str::from_utf8(line)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| HomeError::Protocol("invalid RESP length/integer".into()))?;
    match *kind {
        b':' => Ok(Some((Frame::Integer(value), next))),
        b'$' => {
            if value == -1 {
                return Ok(Some((Frame::Bulk(None), next)));
            }
            let size = usize::try_from(value)
                .map_err(|_| HomeError::Protocol("negative RESP length".into()))?;
            if size > bulk_limit {
                return Err(HomeError::Protocol("RESP bulk limit".into()));
            }
            let end = next
                .checked_add(size)
                .ok_or_else(|| HomeError::Protocol("RESP size overflow".into()))?;
            if input.len() < end + 2 {
                return Ok(None);
            }
            if &input[end..end + 2] != b"\r\n" {
                return Err(HomeError::Protocol("RESP bulk terminator".into()));
            }
            Ok(Some((
                Frame::Bulk(Some(Bytes::copy_from_slice(&input[next..end]))),
                end + 2,
            )))
        }
        b'*' => {
            if value == -1 {
                return Ok(Some((Frame::Array(None), next)));
            }
            let count = usize::try_from(value)
                .map_err(|_| HomeError::Protocol("negative RESP array length".into()))?;
            if count > 1_000_000 {
                return Err(HomeError::Protocol("RESP array limit".into()));
            }
            let mut entries = Vec::with_capacity(count.min(64));
            let mut next = next;
            for _ in 0..count {
                let Some((entry, used)) = parse_at(input, next, depth + 1, bulk_limit, line_limit)?
                else {
                    return Ok(None);
                };
                entries.push(entry);
                next = used;
            }
            Ok(Some((Frame::Array(Some(entries)), next)))
        }
        _ => Err(HomeError::Protocol("unsupported RESP frame".into())),
    }
}
pub fn decode(input: &mut BytesMut) -> Result<Option<Frame>> {
    match parse_at(input, 0, 0, 64 * 1024 * 1024, 64 * 1024 * 1024)? {
        Some((frame, size)) => {
            input.advance(size);
            Ok(Some(frame))
        }
        None => Ok(None),
    }
}
pub struct Connection<S> {
    pub stream: S,
    buffer: BytesMut,
}
impl<S: AsyncRead + AsyncWrite + Unpin> Connection<S> {
    pub fn new(stream: S) -> Self {
        Self {
            stream,
            buffer: BytesMut::with_capacity(8192),
        }
    }
    pub async fn send(&mut self, args: &[&[u8]]) -> Result<()> {
        self.stream.write_all(&encode_command(args)).await?;
        self.stream.flush().await?;
        Ok(())
    }
    pub async fn receive(&mut self) -> Result<Frame> {
        self.receive_limited(64 * 1024 * 1024, 64 * 1024 * 1024)
            .await
    }
    pub async fn receive_limited(&mut self, bulk_limit: usize, line_limit: usize) -> Result<Frame> {
        loop {
            if let Some((frame, size)) = parse_at(&self.buffer, 0, 0, bulk_limit, line_limit)? {
                self.buffer.advance(size);
                return Ok(frame);
            }
            if self.buffer.len() >= bulk_limit.saturating_add(line_limit).min(64 * 1024 * 1024) {
                return Err(HomeError::Protocol("RESP buffer limit".into()));
            }
            if self.stream.read_buf(&mut self.buffer).await? == 0 {
                return Err(HomeError::Io(std::io::Error::from(
                    std::io::ErrorKind::UnexpectedEof,
                )));
            }
        }
    }
    pub async fn command(&mut self, args: &[&[u8]]) -> Result<Frame> {
        self.send(args).await?;
        self.receive().await
    }
}
