use bytes::{Bytes, BytesMut};

#[derive(Debug, Default)]
pub struct SseDecoder {
    pending: BytesMut,
    scan: usize,
}

impl SseDecoder {
    pub fn push(&mut self, bytes: &[u8]) {
        self.pending.extend_from_slice(bytes);
    }

    pub(crate) fn push_bounded(&mut self, bytes: &[u8]) -> bool {
        if self.pending.len().saturating_add(bytes.len()) > 8 << 20 {
            return false;
        }
        self.push(bytes);
        true
    }

    pub fn next_frame(&mut self) -> Option<Bytes> {
        while self.scan < self.pending.len() {
            let i = self.scan;
            let remaining = &self.pending[i..];
            let delimiter = if remaining.starts_with(b"\n\n") {
                2
            } else if remaining.starts_with(b"\r\n\r\n") {
                4
            } else if remaining.starts_with(b"\r\r") {
                2
            } else {
                0
            };
            if delimiter != 0 {
                self.scan = 0;
                return Some(self.pending.split_to(i + delimiter).freeze());
            }
            if (remaining[0] == b'\r' && remaining.len() < 4 && b"\r\n\r\n".starts_with(remaining))
                || remaining == b"\n"
            {
                return None;
            }
            self.scan += 1;
        }
        None
    }

    pub fn finish(&mut self) -> Option<Bytes> {
        self.scan = 0;
        (!self.pending.is_empty()).then(|| self.pending.split().freeze())
    }
}

pub fn event_data(frame: &[u8]) -> Vec<u8> {
    let mut data = Vec::new();
    let mut first = true;
    for line in frame.split(|b| *b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if let Some(value) = line.strip_prefix(b"data:") {
            if !first {
                data.push(b'\n');
            }
            data.extend_from_slice(value.strip_prefix(b" ").unwrap_or(value));
            first = false;
        }
    }
    data
}
