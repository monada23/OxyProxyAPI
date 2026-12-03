use axum::body::Body;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use std::io;
use tokio::io::{AsyncReadExt, BufReader};
use tokio_util::{
    io::{ReaderStream, StreamReader},
    sync::CancellationToken,
};

/// wreq handles labeled encodings. Some Anthropic proxies omit the gzip header.
pub async fn sniff_gzip(body: Body, cancel: CancellationToken) -> Result<Body, io::Error> {
    let input = body
        .into_data_stream()
        .map(|result| result.map_err(io::Error::other));
    let mut reader = StreamReader::new(input);
    let mut prefix = [0u8; 2];
    let mut used = 0;
    while used < prefix.len() {
        let read = tokio::select! {_ = cancel.cancelled()=>return Err(io::Error::new(io::ErrorKind::Interrupted,"request cancelled")),result=reader.read(&mut prefix[used..])=>result?};
        if read == 0 {
            break;
        }
        used += read;
    }
    let gzip = used == 2 && prefix == [0x1f, 0x8b];
    let reader = std::io::Cursor::new(Bytes::copy_from_slice(&prefix[..used])).chain(reader);
    if gzip {
        let mut decoder =
            async_compression::tokio::bufread::GzipDecoder::new(BufReader::new(reader));
        decoder.multiple_members(true);
        let output = ReaderStream::new(decoder);
        Ok(Body::from_stream(stream::unfold(
            (output, cancel),
            |(mut output, cancel)| async move {
                tokio::select! {_ = cancel.cancelled()=>None,item=output.next()=>item.map(|item|(item,(output,cancel)))}
            },
        )))
    } else {
        let output = ReaderStream::new(reader);
        Ok(Body::from_stream(stream::unfold(
            (output, cancel),
            |(mut output, cancel)| async move {
                tokio::select! {_ = cancel.cancelled()=>None,item=output.next()=>item.map(|item|(item,(output,cancel)))}
            },
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;
    use std::io::Write;
    #[tokio::test]
    async fn missing_header_gzip_and_plain_prefix_survive() {
        let raw = b"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(raw).unwrap();
        let encoded = encoder.finish().unwrap();
        let chunks = encoded
            .into_iter()
            .map(|byte| Ok::<_, io::Error>(Bytes::from(vec![byte])));
        let decoded = sniff_gzip(
            Body::from_stream(stream::iter(chunks)),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .to_bytes();
        assert_eq!(decoded.as_ref(), raw);
        let plain = sniff_gzip(
            Body::from(Bytes::copy_from_slice(raw)),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .to_bytes();
        assert_eq!(plain.as_ref(), raw);
    }
}
