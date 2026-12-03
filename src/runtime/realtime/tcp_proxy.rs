use crate::{
    runtime::{Result, RuntimeError},
    transport::{ProxyConfig, Transport},
};
use std::{
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

pub(super) fn public_proxy_target(ip: IpAddr) -> bool {
    let ip = match ip {
        IpAddr::V6(ip) if ip.to_ipv4_mapped().is_some() => IpAddr::V4(ip.to_ipv4_mapped().unwrap()),
        ip => ip,
    };
    let blocked = match ip {
        IpAddr::V4(ip) => {
            let value = u32::from(ip);
            [
                (0x00000000, 8),
                (0x0a000000, 8),
                (0x64400000, 10),
                (0x7f000000, 8),
                (0xa9fe0000, 16),
                (0xac100000, 12),
                (0xc0000000, 24),
                (0xc0000200, 24),
                (0xc0586300, 24),
                (0xc0a80000, 16),
                (0xc6120000, 15),
                (0xc6336400, 24),
                (0xcb007100, 24),
                (0xe0000000, 4),
                (0xf0000000, 4),
            ]
            .iter()
            .any(|&(base, bits)| value >> (32 - bits) == base >> (32 - bits))
        }
        IpAddr::V6(ip) => {
            let value = u128::from(ip);
            [
                (0, 96),
                (0xffff00000000, 96),
                (0x0064ff9b000000000000000000000000, 96),
                (0x0064ff9b000100000000000000000000, 48),
                (0x01000000000000000000000000000000, 64),
                (0x20010000000000000000000000000000, 23),
                (0x20010db8000000000000000000000000, 32),
                (0x20020000000000000000000000000000, 16),
                (0x3fff0000000000000000000000000000, 20),
                (0x5f000000000000000000000000000000, 16),
                (0xfc000000000000000000000000000000, 7),
                (0xfe800000000000000000000000000000, 10),
                (0xfec00000000000000000000000000000, 10),
                (0xff000000000000000000000000000000, 8),
            ]
            .iter()
            .any(|&(base, bits)| value >> (128 - bits) == base >> (128 - bits))
        }
    };
    !blocked && super::media::is_public_ip(ip)
}
fn invalid(message: &str) -> RuntimeError {
    RuntimeError::Invalid(message.into())
}
fn credentials(sdp: &str) -> Result<(String, String)> {
    let mut current = (String::new(), String::new());
    let mut session = current.clone();
    let mut media = Vec::new();
    let mut in_media = false;
    for raw in sdp.lines() {
        let line = raw.trim_end_matches('\r');
        if line.starts_with("m=") {
            if in_media {
                media.push(current.clone());
            } else {
                session = current.clone();
                in_media = true;
            }
            current = session.clone();
        } else if let Some(value) = line.strip_prefix("a=ice-ufrag:") {
            current.0 = value.trim().into();
        } else if let Some(value) = line.strip_prefix("a=ice-pwd:") {
            current.1 = value.trim().into();
        }
    }
    media.push(current);
    let selected = media
        .first()
        .ok_or_else(|| invalid("SDP has no ICE credentials"))?;
    if selected.0.is_empty() || selected.1.is_empty() || media.iter().any(|value| value != selected)
    {
        return Err(invalid(
            "SDP must use one complete bundled ICE credential pair",
        ));
    }
    Ok(selected.clone())
}
fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 == 1 { 0xedb88320 } else { 0 };
        }
    }
    !crc
}
fn validate_stun(payload: &[u8], expected: &str, password: &str) -> Result<()> {
    if payload.len() < 20
        || payload.len() > 4096
        || payload[..2] != [0, 1]
        || payload[4..8] != [0x21, 0x12, 0xa4, 0x42]
        || usize::from(u16::from_be_bytes([payload[2], payload[3]])) + 20 != payload.len()
    {
        return Err(invalid("invalid initial ICE-TCP binding request"));
    }
    let (mut position, mut user, mut integrity, mut fingerprint) = (20, None, None, None);
    while position < payload.len() {
        if position + 4 > payload.len() {
            return Err(invalid("truncated ICE-TCP STUN attribute"));
        }
        let kind = u16::from_be_bytes([payload[position], payload[position + 1]]);
        let size = usize::from(u16::from_be_bytes([
            payload[position + 2],
            payload[position + 3],
        ]));
        let end = position + 4 + size;
        if end > payload.len() {
            return Err(invalid("truncated ICE-TCP STUN attribute"));
        }
        match kind {
            0x0006 => {
                if user.replace(&payload[position + 4..end]).is_some() {
                    return Err(invalid("duplicate ICE username"));
                }
            }
            0x0008 => {
                if size != 20 || integrity.replace(position).is_some() {
                    return Err(invalid("invalid ICE integrity"));
                }
            }
            0x8028 => {
                if size != 4 || end != payload.len() || fingerprint.replace(position).is_some() {
                    return Err(invalid("invalid ICE fingerprint"));
                }
            }
            _ => {}
        }
        position = end + (4 - size % 4) % 4;
    }
    if position != payload.len() || user != Some(expected.as_bytes()) {
        return Err(invalid("ICE username does not match media session"));
    }
    let mi = integrity.ok_or_else(|| invalid("ICE integrity missing"))?;
    let fp = fingerprint.ok_or_else(|| invalid("ICE fingerprint missing"))?;
    if mi >= fp {
        return Err(invalid("ICE integrity order invalid"));
    }
    let mut authenticated = payload[..mi].to_vec();
    authenticated[2..4].copy_from_slice(
        &u16::try_from(mi + 24 - 20)
            .map_err(|_| invalid("ICE integrity length"))?
            .to_be_bytes(),
    );
    let signature = btls::hash::hmac_sha1(password.as_bytes(), &authenticated)
        .map_err(|error| RuntimeError::Storage(error.to_string()))?;
    if !btls::memcmp::eq(&signature, &payload[mi + 4..mi + 24]) {
        return Err(invalid("ICE message integrity invalid"));
    }
    let fingerprint = u32::from_be_bytes(payload[fp + 4..fp + 8].try_into().unwrap());
    if crc32(&payload[..fp]) ^ 0x5354554e != fingerprint {
        return Err(invalid("ICE fingerprint invalid"));
    }
    Ok(())
}
async fn authenticated_frame(
    stream: &mut TcpStream,
    expected: &str,
    password: &str,
) -> Result<Vec<u8>> {
    let length = stream.read_u16().await?;
    if !(20..=4096).contains(&length) {
        return Err(invalid("invalid ICE-TCP frame length"));
    }
    let mut frame = vec![0u8; usize::from(length) + 2];
    frame[..2].copy_from_slice(&length.to_be_bytes());
    stream.read_exact(&mut frame[2..]).await?;
    validate_stun(&frame[2..], expected, password)?;
    Ok(frame)
}

pub(super) struct CandidateTunnels {
    cancel: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}
impl CandidateTunnels {
    pub async fn close(mut self) {
        self.cancel.cancel();
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
    }
}
impl Drop for CandidateTunnels {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
pub(super) async fn prepare(
    answer: &str,
    offer: &str,
    transport: Arc<Transport>,
    proxy: ProxyConfig,
    cancel: &CancellationToken,
) -> Result<(String, CandidateTunnels)> {
    if answer.len() > 2 * 1024 * 1024 {
        return Err(invalid("SDP too large"));
    }
    let (remote_user, password) = credentials(answer)?;
    let (local_user, _) = credentials(offer)?;
    let expected = Arc::<str>::from(format!("{remote_user}:{local_user}"));
    let password = Arc::<str>::from(password);
    let cancelled = cancel.child_token();
    let mut tunnels = CandidateTunnels {
        cancel: cancelled.clone(),
        tasks: Vec::new(),
    };
    let mut lines = Vec::new();
    let mut count = 0;
    for raw in answer.lines() {
        let line = raw.trim_end_matches('\r');
        let Some(candidate) = line.strip_prefix("a=candidate:") else {
            lines.push(line.to_owned());
            continue;
        };
        count += 1;
        if count > 64 {
            return Err(invalid("upstream WebRTC answer exceeds 64 candidates"));
        }
        let mut fields: Vec<String> = candidate.split_whitespace().map(str::to_owned).collect();
        if fields.len() < 8 || fields[6] != "typ" {
            return Err(invalid("malformed upstream ICE candidate"));
        }
        let port = fields[5]
            .parse::<u16>()
            .map_err(|_| invalid("invalid upstream ICE port"))?;
        if !fields[2].eq_ignore_ascii_case("tcp")
            || fields[1] != "1"
            || fields[7] != "host"
            || !fields[8..]
                .chunks_exact(2)
                .any(|pair| pair[0] == "tcptype" && pair[1] == "passive")
        {
            continue;
        }
        if port != 443 {
            return Err(invalid("upstream TCP candidate uses disallowed port"));
        }
        let ip = fields[4]
            .parse::<IpAddr>()
            .map_err(|_| invalid("upstream TCP candidate address must be an IP"))?;
        if !public_proxy_target(ip) {
            return Err(invalid(
                "upstream TCP candidate address must be globally routable",
            ));
        }
        if tunnels.tasks.len() >= 16 {
            return Err(invalid(
                "upstream WebRTC answer exceeds 16 TCP proxy candidates",
            ));
        }
        let listener = TcpListener::bind(if ip.is_ipv4() {
            "127.0.0.1:0"
        } else {
            "[::1]:0"
        })
        .await?;
        let local = listener.local_addr()?;
        fields[4] = local.ip().to_string();
        fields[5] = local.port().to_string();
        lines.push(format!("a=candidate:{}", fields.join(" ")));
        let target = SocketAddr::new(ip, port).to_string();
        let transport = transport.clone();
        let proxy = proxy.clone();
        let cancel = cancelled.clone();
        let expected = expected.clone();
        let password = password.clone();
        tunnels.tasks.push(tokio::spawn(async move{let slots=Arc::new(Semaphore::new(4));let claimed=Arc::new(AtomicBool::new(false));let mut connections=JoinSet::new();loop{tokio::select!{_=cancel.cancelled()=>break,result=listener.accept()=>{let Ok((mut stream,_))=result else{break};if claimed.load(Ordering::Acquire){break;}let Ok(slot)=slots.clone().try_acquire_owned()else{continue;};let expected=expected.clone();let password=password.clone();let claimed=claimed.clone();let transport=transport.clone();let target=target.clone();let proxy=proxy.clone();let cancel=cancel.clone();connections.spawn(async move{let _slot=slot;let forward=async{let frame=authenticated_frame(&mut stream,&expected,&password).await?;if claimed.swap(true,Ordering::AcqRel){return Err(invalid("ICE candidate already claimed"));}let mut upstream=transport.connect(&target,proxy).await.map_err(|error|RuntimeError::Storage(error.to_string()))?;upstream.write_all(&frame).await?;tokio::io::copy_bidirectional(&mut stream,&mut upstream).await?;Ok::<_,RuntimeError>(())};tokio::select!{_=cancel.cancelled()=>{},result=forward=>{if let Err(error)=result{tracing::debug!(%error,"media TCP candidate connection closed");}}}});},Some(_)=connections.join_next(),if !connections.is_empty()=>{}}}connections.abort_all();while connections.join_next().await.is_some(){}}));
    }
    if tunnels.tasks.is_empty() {
        return Err(invalid(
            "upstream WebRTC answer has no supported public TCP passive candidate on port 443",
        ));
    }
    Ok((format!("{}\r\n", lines.join("\r\n")), tunnels))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn globally_routable_proxy_targets_only() {
        for ip in [
            "0.1.1.1",
            "100.64.0.1",
            "192.0.2.1",
            "198.19.0.1",
            "203.0.113.1",
            "::1",
            "::ffff:127.0.0.1",
            "64:ff9b::8.8.8.8",
            "2001:db8::1",
            "3fff::1",
        ] {
            assert!(!public_proxy_target(ip.parse().unwrap()), "{ip}");
        }
        for ip in ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"] {
            assert!(public_proxy_target(ip.parse().unwrap()), "{ip}");
        }
    }
    #[test]
    fn binding_requires_session_and_integrity() {
        let mut raw = vec![0; 20];
        raw[1] = 1;
        raw[4..8].copy_from_slice(&[0x21, 0x12, 0xa4, 0x42]);
        assert!(validate_stun(&raw, "remote:local", "password").is_err());
    }
}
