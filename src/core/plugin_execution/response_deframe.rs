use crate::translate::codex::SseDecoder;
use bytes::Bytes;

// Bound only retained partial events, not bare payloads or total stream length.
const MAX_PENDING_EVENT: usize = 16 << 20;

#[derive(Default)]
pub(super) struct Deframer {
    decoder: SseDecoder,
    saw_sse: bool,
}

impl Deframer {
    pub(super) fn feed(&mut self, payload: Bytes) -> Result<Vec<Bytes>, std::io::Error> {
        if payload.is_empty() {
            return Ok(Vec::new());
        }
        if self.decoder.buffered().is_empty() && !self.saw_sse && !can_begin(&payload) {
            return Ok(vec![payload]);
        }
        self.decoder.push(&payload);
        let mut out = Vec::new();
        while !self.decoder.buffered().is_empty() {
            let buffer = self.decoder.buffered();
            if let Some(end) = buffer.iter().position(|byte| *byte == b'\n') {
                let line = &buffer[..end];
                if line.is_empty() || line == b"\r" {
                    let _ = self.decoder.next_frame();
                    continue;
                }
            }
            if !buffer.starts_with(b"data:")
                && !buffer.starts_with(b"event:")
                && !buffer.starts_with(b":")
            {
                if partial_prefix(buffer) {
                    break;
                }
                if self.saw_sse {
                    let Some(end) = buffer.iter().position(|byte| *byte == b'\n') else {
                        break;
                    };
                    let mut pending = self.decoder.finish().expect("nonempty decoder");
                    out.push(pending.split_to(end + 1));
                    self.decoder.push(&pending);
                    continue;
                }
                out.extend(self.decoder.finish());
                break;
            }
            let Some(event) = self.decoder.next_frame() else {
                break;
            };
            self.saw_sse = true;
            if !comment_only(&event) {
                out.push(event);
            }
        }
        if self.decoder.buffered().len() > MAX_PENDING_EVENT {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "plugin SSE event exceeds buffer limit",
            ));
        }
        Ok(out)
    }

    pub(super) fn finish(&mut self) -> Option<Bytes> {
        let mut value = self.decoder.finish()?;
        let length = value
            .iter()
            .rposition(|byte| !matches!(byte, b'\r' | b'\n'))
            .map_or(0, |index| index + 1);
        value.truncate(length);
        (!value.is_empty()).then_some(value)
    }
}

fn can_begin(value: &[u8]) -> bool {
    value.starts_with(b":")
        || value.starts_with(b"data:")
        || value.starts_with(b"event:")
        || partial_prefix(value)
}

fn partial_prefix(value: &[u8]) -> bool {
    !value.is_empty() && (b"data:".starts_with(value) || b"event:".starts_with(value))
}

fn comment_only(value: &[u8]) -> bool {
    let mut comment = false;
    for line in value.split(|byte| *byte == b'\n') {
        let line = line.trim_ascii();
        if line.is_empty() {
            continue;
        }
        if !line.starts_with(b":") {
            return false;
        }
        comment = true;
    }
    comment
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragmented_sse_and_bare_boundaries() {
        let mut decoder = Deframer::default();
        for value in [
            b"\n{\n  \"first\": 1\n}".as_slice(),
            b"{\"second\":2}",
            b"unterminated text",
        ] {
            assert_eq!(
                decoder.feed(Bytes::copy_from_slice(value)).unwrap(),
                [Bytes::copy_from_slice(value)]
            );
        }
        assert!(decoder.feed(Bytes::from_static(b"da")).unwrap().is_empty());
        assert!(
            decoder
                .feed(Bytes::from_static(b"ta: {\"a\":1}\r\n\r"))
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            decoder
                .feed(Bytes::from_static(
                    b"\n: ping\n\ndata: {\"b\":2}\n\ndata: [DONE]\r"
                ))
                .unwrap(),
            [
                Bytes::from_static(b"data: {\"a\":1}\r\n\r\n"),
                Bytes::from_static(b"data: {\"b\":2}\n\n")
            ]
        );
        assert_eq!(decoder.finish().unwrap(), "data: [DONE]");
        assert!(decoder.finish().is_none());
    }

    #[test]
    fn established_sse_drops_only_framing_and_flushes_partial() {
        let mut decoder = Deframer::default();
        assert_eq!(
            decoder
                .feed(Bytes::from_static(b"event: a\ndata: one\n\n"))
                .unwrap()
                .len(),
            1
        );
        assert!(
            decoder
                .feed(Bytes::from_static(b"\n\r\nda"))
                .unwrap()
                .is_empty()
        );
        assert_eq!(decoder.finish().unwrap(), "da");
    }
}
