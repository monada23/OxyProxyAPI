// CLIProxyAPI's tunnel deliberately accepts opaque text bytes and installs no upgraded I/O deadlines.
// A small RFC 6455 reader preserves those semantics (including non-fatal invalid control UTF-8).
use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use super::protocol::{MAX_CONTROL, MAX_MESSAGE};

pub(super) enum Incoming {
    Text(Bytes),
    Binary(Bytes),
    Ping(Bytes),
    Close(Option<u16>),
}

pub(super) enum ReadError {
    Io,
    Close(u16, &'static str),
}

pub(super) struct Reader<R> {
    input: R,
    fragmented: Option<u8>,
    message: BytesMut,
}

impl<R: AsyncRead + Unpin> Reader<R> {
    pub(super) fn new(input: R) -> Self {
        Self { input, fragmented: None, message: BytesMut::new() }
    }

    pub(super) async fn next(&mut self) -> Result<Incoming, ReadError> {
        loop {
            let mut header = [0_u8; 2];
            self.input.read_exact(&mut header).await.map_err(|_| ReadError::Io)?;
            let final_frame = header[0] & 0x80 != 0;
            let opcode = header[0] & 0x0f;
            let protocol_error = || ReadError::Close(1002, "");
            if header[0] & 0x70 != 0 || header[1] & 0x80 == 0 { return Err(protocol_error()); }
            match opcode {
                1 | 2 if self.fragmented.is_none() => {},
                0 if self.fragmented.is_some() => {},
                8..=10 if final_frame && header[1] & 0x7f <= 125 => {},
                _ => return Err(protocol_error()),
            }
            let length = match header[1] & 0x7f {
                126 => self.input.read_u16().await.map(u64::from).map_err(|_| ReadError::Io)?,
                127 => {
                    let n = self.input.read_u64().await.map_err(|_| ReadError::Io)?;
                    if n >> 63 != 0 { return Err(protocol_error()); }
                    n
                },
                n => u64::from(n),
            };
            let mut mask = [0_u8; 4];
            self.input.read_exact(&mut mask).await.map_err(|_| ReadError::Io)?;
            if opcode >= 8 {
                let mut payload = [0_u8; 125];
                let size = length as usize;
                self.input.read_exact(&mut payload[..size]).await.map_err(|_| ReadError::Io)?;
                for (i, b) in payload[..size].iter_mut().enumerate() { *b ^= mask[i % 4]; }
                match opcode {
                    8 => {
                        if size == 1 { return Err(protocol_error()); }
                        let code = if size >= 2 {
                            let code = u16::from_be_bytes([payload[0], payload[1]]);
                            if !matches!(code, 1000..=1003 | 1007..=1013 | 3000..=4999)
                                || std::str::from_utf8(&payload[2..size]).is_err() {
                                return Err(protocol_error());
                            }
                            Some(code)
                        } else { None };
                        return Ok(Incoming::Close(code));
                    },
                    9 => return Ok(Incoming::Ping(Bytes::copy_from_slice(&payload[..size]))),
                    _ => continue,
                }
            }
            let kind = self.fragmented.unwrap_or(opcode);
            let limit = if kind == 1 { MAX_CONTROL } else { MAX_MESSAGE };
            if length > (limit - self.message.len()) as u64 {
                return Err(ReadError::Close(1009, if kind == 1 { "control frame exceeds 4096 bytes" } else { "binary frame exceeds maximum allowed size" }));
            }
            let start = self.message.len();
            self.message.resize(start + length as usize, 0);
            self.input.read_exact(&mut self.message[start..]).await.map_err(|_| ReadError::Io)?;
            for (i, b) in self.message[start..].iter_mut().enumerate() { *b ^= mask[i % 4]; }
            if !final_frame { self.fragmented = Some(kind); continue; }
            self.fragmented = None;
            let payload = self.message.split().freeze();
            return Ok(if kind == 1 { Incoming::Text(payload) } else { Incoming::Binary(payload) });
        }
    }
}

pub(super) async fn write(output: &mut (impl AsyncWrite + Unpin), opcode: u8, payload: &[u8]) -> std::io::Result<()> {
    let mut header = [0_u8; 10];
    header[0] = 0x80 | opcode;
    let size = match payload.len() {
        n @ 0..=125 => { header[1] = n as u8; 2 },
        n @ 126..=65535 => { header[1] = 126; header[2..4].copy_from_slice(&(n as u16).to_be_bytes()); 4 },
        n => { header[1] = 127; header[2..10].copy_from_slice(&(n as u64).to_be_bytes()); 10 },
    };
    output.write_all(&header[..size]).await?;
    output.write_all(payload).await?;
    output.flush().await
}
