use super::usage_output::UsageOutput;
use crate::{config::Config, http::legacy::ManagementAuth};
use std::{
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    sync::mpsc,
};

const USAGE_REFRESH: &[u8] = br#"{"support_refresh":true}"#;
const USAGE_CHANNEL: &str = "usage";
const ERRORS_CHANNEL: &str = "errors";
const MAX_ARRAY: usize = 1024;
const MAX_BULK: usize = 64 * 1024;
const MAX_FRAME: usize = 64 * 1024;
const MAX_LINE: usize = 64 * 1024;

#[derive(Clone)]
pub struct RedisOutput {
    pub config: Arc<std::sync::RwLock<Arc<Config>>>,
    pub management: ManagementAuth,
    pub usage: UsageOutput,
    enabled: Arc<AtomicBool>,
}

impl RedisOutput {
    pub fn new(
        config: Arc<std::sync::RwLock<Arc<Config>>>,
        management: ManagementAuth,
        usage: UsageOutput,
    ) -> Self {
        Self {
            config,
            management,
            usage,
            enabled: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
        if !enabled {
            self.usage.clear();
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    pub async fn publish_usage(&self, payload: bytes::Bytes) {
        if self.enabled() && !payload.is_empty() {
            let seconds = self.retention_seconds();
            self.usage.publish(payload, Duration::from_secs(seconds));
        }
    }

    pub fn publish_error(&self, payload: bytes::Bytes) {
        if self.enabled() {
            self.usage.publish_error(payload);
        }
    }

    pub async fn pop_oldest(&self, count: usize) -> Vec<bytes::Bytes> {
        if !self.enabled() {
            return Vec::new();
        }
        self.usage
            .pop_oldest(count, Duration::from_secs(self.retention_seconds()))
    }

    pub fn subscribe_usage(&self) -> (mpsc::Receiver<bytes::Bytes>, Box<dyn FnOnce() + Send>) {
        self.usage.subscribe(Some(bytes::Bytes::from_static(USAGE_REFRESH)))
    }

    pub fn subscribe_errors(&self) -> (mpsc::Receiver<bytes::Bytes>, Box<dyn FnOnce() + Send>) {
        self.usage.subscribe_errors()
    }

    pub fn notify_usage_refresh(&self) {
        self.usage
            .publish_refresh(bytes::Bytes::from_static(br#"{"refresh":true}"#));
    }

    fn retention_seconds(&self) -> u64 {
        let config = self.config.read().unwrap().clone();
        let seconds = config
            .get("redis-usage-queue-retention-seconds")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(60);
        if seconds <= 0 { 60 } else { seconds.min(3600) as u64 }
    }

    /// Serve the source-compatible RESP usage endpoint on the shared listener.
    /// The connection owns its subscription until EOF, unsubscribe, QUIT, or shutdown.
    pub async fn handle<S>(&self, mut stream: S, remote: SocketAddr) -> std::io::Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let config = self.config.read().unwrap().clone();
        if config
            .get("home.enabled")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
        {
            stream
                .write_all(b"-ERR redis usage output disabled in home mode\r\n")
                .await?;
            return Ok(());
        }
        let remote_ip = canonical_ip(remote.ip());
        let ip = remote_ip.to_string();
        let local = remote_ip == IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
            || remote_ip == IpAddr::V6(std::net::Ipv6Addr::LOCALHOST);
        let (read_half, mut writer) = tokio::io::split(stream);
        let mut reader = BufReader::new(read_half);
        let auth_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut authed = false;

        loop {
            if !self.enabled() {
                return Ok(());
            }
            let read = read_array(&mut reader);
            let result = if authed {
                read.await
            } else {
                match tokio::time::timeout_at(auth_deadline, read).await {
                    Ok(result) => result,
                    Err(_) => return Ok(()),
                }
            };
            let args = match result {
                Ok(args) => args,
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(error) => {
                    write_error(&mut writer, &format!("ERR {error}")).await?;
                    return Ok(());
                }
            };
            if args.is_empty() {
                write_error(&mut writer, "ERR empty command").await?;
                continue;
            }
            let command = args
                .first()
                .map(|value| value.trim().to_ascii_uppercase())
                .unwrap_or_default();
            if command != "AUTH" && !authed {
                let ban = self.management.authenticate(&ip, local, None).err();
                if let Some((_, message)) = ban.filter(|(status, message)| {
                    *status == http::StatusCode::FORBIDDEN
                        && message.starts_with("IP banned due to too many failed attempts")
                }) {
                    write_error(&mut writer, &format!("ERR {message}")).await?;
                } else {
                    write_error(&mut writer, "NOAUTH Authentication required.").await?;
                }
                continue;
            }
            match command.as_str() {
                "AUTH" if args.len() == 2 || args.len() == 3 => {
                    match self
                        .management
                        .authenticate(&ip, local, args.last().map(String::as_str))
                    {
                        Ok(()) => {
                            authed = true;
                            write_simple(&mut writer, "OK").await?;
                        }
                        Err((_, message)) => {
                            let message = if message.is_empty() {
                                "remote management disabled"
                            } else {
                                &message
                            };
                            write_error(&mut writer, &format!("ERR {message}")).await?;
                        }
                    }
                }
                "AUTH" => {
                    let ban = self.management.authenticate(&ip, local, None).err();
                    if let Some((_, message)) = ban.filter(|(status, message)| {
                        *status == http::StatusCode::FORBIDDEN
                            && message.starts_with("IP banned due to too many failed attempts")
                    }) {
                        write_error(&mut writer, &format!("ERR {message}")).await?;
                    } else {
                        write_error(
                            &mut writer,
                            "ERR wrong number of arguments for 'auth' command",
                        )
                        .await?;
                    }
                }
                "LPOP" | "RPOP" => {
                    let (count, has_count) = match pop_count(&args, &command) {
                        Ok(value) => value,
                        Err(message) => {
                            write_error(&mut writer, message).await?;
                            continue;
                        }
                    };
                    if !args.get(1).is_some_and(|channel| channel.trim() == USAGE_CHANNEL) {
                        write_error(&mut writer, &format!("ERR unsupported channel '{}'", args[1].trim())).await?;
                        continue;
                    }
                    let items = self.pop_oldest(count).await;
                    if has_count {
                        write_bulk_array(&mut writer, &items).await?;
                    } else if let Some(item) = items.first() {
                        write_bulk(&mut writer, item).await?;
                    } else {
                        writer.write_all(b"$-1\r\n").await?;
                    }
                }
                "SUBSCRIBE" => {
                    if args.len() != 2 {
                        write_error(&mut writer, "ERR wrong number of arguments for 'subscribe' command").await?;
                        continue;
                    }
                    let channel = args[1].trim();
                    let Some((mut messages, unsubscribe)) = self.subscribe_channel(channel) else {
                        write_error(&mut writer, &format!("ERR unsupported channel '{channel}'"))
                            .await?;
                        continue;
                    };
                    let unsubscribe = Unsubscribe(Some(unsubscribe));
                    write_pubsub_subscribe(&mut writer, channel, 1).await?;
                    stream_subscription(reader, &mut writer, channel, &mut messages, unsubscribe)
                        .await?;
                    return Ok(());
                }
                _ => write_error(&mut writer, &format!("ERR unknown command '{}'", command.to_ascii_lowercase())).await?,
            }
        }
    }

    fn subscribe_channel(
        &self,
        channel: &str,
    ) -> Option<(mpsc::Receiver<bytes::Bytes>, Box<dyn FnOnce() + Send>)> {
        match channel {
            USAGE_CHANNEL => Some(self.subscribe_usage()),
            ERRORS_CHANNEL => Some(self.subscribe_errors()),
            _ => None,
        }
    }
}

struct Unsubscribe(Option<Box<dyn FnOnce() + Send>>);
impl Drop for Unsubscribe {
    fn drop(&mut self) {
        if let Some(unsubscribe) = self.0.take() {
            unsubscribe();
        }
    }
}
struct ReaderTask(tokio::task::JoinHandle<()>);
impl Drop for ReaderTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn stream_subscription<R, W>(
    mut reader: BufReader<R>,
    writer: &mut W,
    channel: &str,
    messages: &mut mpsc::Receiver<bytes::Bytes>,
    _unsubscribe: Unsubscribe,
) -> std::io::Result<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin,
{
    let (commands_tx, mut commands) = mpsc::channel(1);
    let _reader_task = ReaderTask(tokio::spawn(async move {
        loop {
            let command = read_array(&mut reader).await;
            let done = command.is_err();
            if commands_tx.send(command).await.is_err() || done {
                return;
            }
        }
    }));
    loop {
        tokio::select! {
            message = messages.recv() => match message {
                Some(message) => write_pubsub_message(writer, channel, &message).await?,
                None => return Ok(()),
            },
            command = commands.recv() => match command {
                Some(Ok(args)) if args.is_empty() => write_error(writer, "ERR empty command").await?,
                Some(Ok(args)) => {
                    let command = args.first().map(|value| value.trim().to_ascii_uppercase()).unwrap_or_default();
                    match command.as_str() {
                        "PING" => {
                            let payload = args.get(1).map_or(&[][..], String::as_bytes);
                            write_pubsub_pong(writer, payload).await?;
                        }
                        "UNSUBSCRIBE" => {
                            write_pubsub_unsubscribe(writer, channel, 0).await?;
                            return Ok(());
                        }
                        "QUIT" => {
                            write_simple(writer, "OK").await?;
                            return Ok(());
                        }
                        _ => write_error(writer, &format!("ERR unknown command '{}'", command.to_ascii_lowercase())).await?,
                    }
                }
                Some(Err(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                Some(Err(error)) => {
                    write_error(writer, &format!("ERR {error}")).await?;
                    return Ok(());
                }
                None => return Ok(()),
            },
        }
    }
}

fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(ip)),
        ip => ip,
    }
}

fn pop_count(args: &[String], command: &str) -> Result<(usize, bool), &'static str> {
    if args.len() != 2 && args.len() != 3 {
        return Err(if command == "LPOP" {
            "ERR wrong number of arguments for 'lpop' command"
        } else {
            "ERR wrong number of arguments for 'rpop' command"
        });
    }
    if args.len() == 2 {
        return Ok((1, false));
    }
    match args[2].trim().parse::<isize>() {
        Ok(count) if count > 0 => Ok((count as usize, true)),
        _ => Err("ERR value is not an integer or out of range"),
    }
}

async fn read_array<R: AsyncRead + Unpin>(reader: &mut R) -> std::io::Result<Vec<String>> {
    if reader.read_u8().await? != b'*' {
        return Err(protocol("protocol error"));
    }
    let count = read_line(reader)
        .await?
        .parse::<usize>()
        .map_err(|_| protocol("protocol error"))?;
    if count > MAX_ARRAY {
        return Err(protocol("protocol error"));
    }
    let mut args = Vec::with_capacity(count);
    let mut remaining = MAX_FRAME;
    for _ in 0..count {
        let prefix = reader.read_u8().await?;
        let value = match prefix {
            b'$' => read_bulk(reader, &mut remaining).await?,
            b'+' | b':' => {
                let value = read_line(reader).await?;
                if value.len() > remaining {
                    return Err(protocol("protocol error"));
                }
                remaining -= value.len();
                value
            }
            _ => return Err(protocol("protocol error")),
        };
        args.push(value);
    }
    Ok(args)
}

async fn read_bulk<R: AsyncRead + Unpin>(
    reader: &mut R,
    remaining: &mut usize,
) -> std::io::Result<String> {
    let length = read_line(reader)
        .await?
        .parse::<isize>()
        .map_err(|_| protocol("protocol error"))?;
    if length < -1 {
        return Err(protocol("protocol error"));
    }
    if length < 0 {
        return Ok(String::new());
    }
    let length = usize::try_from(length).map_err(protocol)?;
    if length > MAX_BULK || length > *remaining {
        return Err(protocol("bulk string too large"));
    }
    let mut value = vec![0; length + 2];
    reader.read_exact(&mut value).await?;
    if value[length..] != *b"\r\n" {
        return Err(protocol("protocol error"));
    }
    *remaining -= length;
    value.truncate(length);
    String::from_utf8(value).map_err(protocol)
}

async fn read_line<R: AsyncRead + Unpin>(reader: &mut R) -> std::io::Result<String> {
    let mut line = Vec::new();
    loop {
        let byte = reader.read_u8().await?;
        if byte == b'\n' {
            break;
        }
        if line.len() >= MAX_LINE + 1 {
            return Err(protocol("protocol error"));
        }
        line.push(byte);
    }
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    if line.len() > MAX_LINE {
        return Err(protocol("protocol error"));
    }
    String::from_utf8(line).map_err(protocol)
}

fn protocol(message: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message.to_string())
}

async fn write_error<W: AsyncWrite + Unpin>(writer: &mut W, value: &str) -> std::io::Result<()> {
    writer.write_all(format!("-{value}\r\n").as_bytes()).await
}
async fn write_simple<W: AsyncWrite + Unpin>(writer: &mut W, value: &str) -> std::io::Result<()> {
    writer.write_all(format!("+{value}\r\n").as_bytes()).await
}
async fn write_bulk<W: AsyncWrite + Unpin>(writer: &mut W, value: &[u8]) -> std::io::Result<()> {
    writer
        .write_all(format!("${}\r\n", value.len()).as_bytes())
        .await?;
    writer.write_all(value).await?;
    writer.write_all(b"\r\n").await
}
async fn write_bulk_array<W: AsyncWrite + Unpin>(
    writer: &mut W,
    values: &[bytes::Bytes],
) -> std::io::Result<()> {
    writer
        .write_all(format!("*{}\r\n", values.len()).as_bytes())
        .await?;
    for value in values {
        write_bulk(writer, value).await?;
    }
    Ok(())
}
async fn write_pubsub_subscribe<W: AsyncWrite + Unpin>(
    writer: &mut W,
    channel: &str,
    count: usize,
) -> std::io::Result<()> {
    writer.write_all(b"*3\r\n").await?;
    write_bulk(writer, b"subscribe").await?;
    write_bulk(writer, channel.as_bytes()).await?;
    writer.write_all(format!(":{count}\r\n").as_bytes()).await
}
async fn write_pubsub_unsubscribe<W: AsyncWrite + Unpin>(
    writer: &mut W,
    channel: &str,
    count: usize,
) -> std::io::Result<()> {
    writer.write_all(b"*3\r\n").await?;
    write_bulk(writer, b"unsubscribe").await?;
    write_bulk(writer, channel.as_bytes()).await?;
    writer.write_all(format!(":{count}\r\n").as_bytes()).await
}
async fn write_pubsub_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    channel: &str,
    payload: &[u8],
) -> std::io::Result<()> {
    writer.write_all(b"*3\r\n").await?;
    write_bulk(writer, b"message").await?;
    write_bulk(writer, channel.as_bytes()).await?;
    write_bulk(writer, payload).await
}
async fn write_pubsub_pong<W: AsyncWrite + Unpin>(
    writer: &mut W,
    payload: &[u8],
) -> std::io::Result<()> {
    writer.write_all(b"*2\r\n").await?;
    write_bulk(writer, b"pong").await?;
    write_bulk(writer, payload).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resp_accepts_all_element_types_and_exact_source_limits() {
        let mut mixed = &b"*3\r\n$4\r\nAUTH\r\n+default\r\n:42\r\n"[..];
        assert_eq!(read_array(&mut mixed).await.unwrap(), ["AUTH", "default", "42"]);
        let mut frame = format!("*{MAX_ARRAY}\r\n").into_bytes();
        for _ in 0..MAX_ARRAY {
            frame.extend_from_slice(b"+\r\n");
        }
        assert_eq!(read_array(&mut frame.as_slice()).await.unwrap().len(), MAX_ARRAY);
        for prefix in [format!("*1\r\n${MAX_BULK}\r\n"), "*1\r\n+".into()] {
            let mut frame = prefix.into_bytes();
            frame.resize(frame.len() + MAX_BULK, b'x');
            frame.extend_from_slice(b"\r\n");
            assert_eq!(read_array(&mut frame.as_slice()).await.unwrap()[0].len(), MAX_BULK);
        }
        let mut frame = b"*2\r\n+PING\r\n".to_vec();
        frame.extend_from_slice(format!("${}\r\n", MAX_FRAME - 4).as_bytes());
        frame.resize(frame.len() + MAX_FRAME - 4, b'x');
        frame.extend_from_slice(b"\r\n");
        let args = read_array(&mut frame.as_slice()).await.unwrap();
        assert_eq!(args.iter().map(String::len).sum::<usize>(), MAX_FRAME);
    }
}
