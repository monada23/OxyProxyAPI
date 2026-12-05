use super::tcp_proxy::CandidateTunnels;
use crate::runtime::{Result, RuntimeError};
use crate::transport::{ProxyConfig, Transport};
use bytes::BytesMut;
use rtc::rtp_transceiver::rtp_sender::{
    RTCRtpCodec, RTCRtpCodecParameters, RTCRtpCodingParameters, RTCRtpEncodingParameters,
    RtpCodecKind,
};
use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use webrtc::{
    data_channel::{DataChannel, DataChannelEvent},
    media_stream::{
        MediaStreamTrack,
        track_local::{TrackLocal, static_rtp::TrackLocalStaticRTP},
        track_remote::{TrackRemote, TrackRemoteEvent},
    },
    peer_connection::{
        MediaEngine, PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
        RTCConfigurationBuilder, RTCIceGatheringState, RTCIceServer, RTCPeerConnectionState,
        RTCSessionDescription,
    },
};
fn err(error: webrtc::error::Error) -> RuntimeError {
    RuntimeError::Storage(error.to_string())
}
#[derive(Clone, Default)]
pub struct MediaConfig {
    pub udp_port_min: u16,
    pub udp_port_max: u16,
    pub public_ip: Option<IpAddr>,
    pub disable_private_remote_ips: bool,
    pub ice_servers: Vec<RTCIceServer>,
    pub bind_ip: Option<IpAddr>,
    pub tcp_addrs: Vec<SocketAddr>,
}
#[derive(Clone)]
struct Handler {
    outgoing: Arc<dyn TrackLocal>,
    outgoing_ssrc: u32,
    channel: watch::Sender<Option<Arc<dyn DataChannel>>>,
    cancel: CancellationToken,
    gathered: watch::Sender<bool>,
}
#[async_trait::async_trait]
impl PeerConnectionEventHandler for Handler {
    async fn on_track(&self, track: Arc<dyn TrackRemote>) {
        let outgoing = self.outgoing.clone();
        let ssrc = self.outgoing_ssrc;
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {_=cancel.cancelled()=>break,event=track.poll()=>match event{Some(TrackRemoteEvent::OnRtpPacket(mut packet))=>{packet.header.ssrc=ssrc;packet.header.payload_type=111;if outgoing.write_rtp(packet).await.is_err(){cancel.cancel();break;}},Some(TrackRemoteEvent::OnEnded)|None=>break,_=>{}}}
            }
        });
    }
    async fn on_data_channel(&self, channel: Arc<dyn DataChannel>) {
        if channel
            .label()
            .await
            .is_ok_and(|label| label == "oai-events")
        {
            self.channel.send_replace(Some(channel));
        } else {
            let _ = channel.close().await;
        }
    }
    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete {
            self.gathered.send_replace(true);
        }
    }
    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        if matches!(
            state,
            RTCPeerConnectionState::Failed | RTCPeerConnectionState::Closed
        ) {
            self.cancel.cancel();
        }
    }
}
fn audio_track() -> Result<(Arc<dyn TrackLocal>, u32)> {
    let mut random = [0u8; 4];
    getrandom::fill(&mut random).map_err(|error| RuntimeError::Storage(error.to_string()))?;
    let ssrc = u32::from_ne_bytes(random);
    Ok((
        Arc::new(TrackLocalStaticRTP::new(MediaStreamTrack::new(
            "audio".into(),
            uuid::Uuid::new_v4().to_string(),
            "audio".into(),
            RtpCodecKind::Audio,
            vec![RTCRtpEncodingParameters {
                rtp_coding_parameters: RTCRtpCodingParameters {
                    ssrc: Some(ssrc),
                    ..Default::default()
                },
                codec: opus(),
                ..Default::default()
            }],
        ))),
        ssrc,
    ))
}
fn opus() -> RTCRtpCodec {
    RTCRtpCodec {
        mime_type: "audio/opus".into(),
        clock_rate: 48000,
        channels: 2,
        sdp_fmtp_line: "minptime=10;useinbandfec=1".into(),
        rtcp_feedback: Vec::new(),
    }
}
async fn peer(
    config: &MediaConfig,
    outgoing: Arc<dyn TrackLocal>,
    remote: (Arc<dyn TrackLocal>, u32),
    cancel: CancellationToken,
    channel: watch::Sender<Option<Arc<dyn DataChannel>>>,
    gathered: watch::Sender<bool>,
) -> Result<Arc<dyn PeerConnection>> {
    let mut engine = MediaEngine::default();
    engine
        .register_codec(
            RTCRtpCodecParameters {
                rtp_codec: opus(),
                payload_type: 111,
                ..Default::default()
            },
            RtpCodecKind::Audio,
        )
        .map_err(err)?;
    let mut settings =
        rtc::peer_connection::configuration::setting_engine::SettingEngineBuilder::default()
            .with_include_loopback_candidate(config.bind_ip.is_some_and(|ip| ip.is_loopback()));
    if let Some(ip) = config.public_ip {
        settings = settings.with_nat_1to1_ips(
            vec![ip.to_string()],
            webrtc::peer_connection::RTCIceCandidateType::Host,
        );
    }
    let settings = settings.build();
    let ip = config.bind_ip.unwrap_or_else(|| "0.0.0.0".parse().unwrap());
    let ports: Vec<_> = if config.udp_port_min > 0 {
        if config.udp_port_max < config.udp_port_min {
            return Err(RuntimeError::Invalid("invalid media UDP range".into()));
        }
        (config.udp_port_min..=config.udp_port_max)
            .map(|port| SocketAddr::new(ip, port))
            .collect()
    } else {
        vec![SocketAddr::new(ip, 0)]
    };
    let mut builder = PeerConnectionBuilder::new()
        .with_configuration(
            RTCConfigurationBuilder::default()
                .with_ice_servers(config.ice_servers.clone())
                .build(),
        )
        .with_media_engine(engine)
        .with_setting_engine(settings)
        .with_handler(Arc::new(Handler {
            outgoing: remote.0,
            outgoing_ssrc: remote.1,
            channel,
            cancel,
            gathered,
        }))
        .with_udp_addrs(ports)
        .with_tcp_addrs(config.tcp_addrs.clone())
        .with_data_channel_send_buffer_limit(1 << 20);
    if config.disable_private_remote_ips {
        builder = builder.with_remote_ip_filter(Arc::new(is_public_ip));
    }
    let pc: Arc<dyn PeerConnection> = Arc::new(builder.build().await.map_err(err)?);
    pc.add_track(outgoing).await.map_err(err)?;
    Ok(pc)
}
pub struct MediaSession {
    pub downstream: Arc<dyn PeerConnection>,
    pub upstream: Arc<dyn PeerConnection>,
    pub cancel: CancellationToken,
    down_gathered: watch::Receiver<bool>,
    up_gathered: watch::Receiver<bool>,
    config: MediaConfig,
    proxy: Option<(Arc<Transport>, ProxyConfig)>,
    tunnels: tokio::sync::Mutex<Option<CandidateTunnels>>,
    tasks: tokio::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    authority: Arc<tokio::sync::RwLock<Option<Arc<crate::core::coordinator::realtime::RealtimeSession>>>>,
}
impl MediaSession {
    pub async fn new(config: MediaConfig) -> Result<Arc<Self>> {
        Self::create(config, None).await
    }
    pub async fn new_with_proxy(
        config: MediaConfig,
        transport: Arc<Transport>,
        proxy: ProxyConfig,
    ) -> Result<Arc<Self>> {
        let proxy = matches!(proxy, ProxyConfig::Explicit(_)).then_some((transport, proxy));
        Self::create(config, proxy).await
    }
    async fn create(
        config: MediaConfig,
        proxy: Option<(Arc<Transport>, ProxyConfig)>,
    ) -> Result<Arc<Self>> {
        let cancel = CancellationToken::new();
        let down_track = audio_track()?;
        let up_track = audio_track()?;
        let (down_tx, down_rx) = watch::channel(None);
        let (up_tx, up_rx) = watch::channel(None);
        let (down_gathered_tx, down_gathered) = watch::channel(false);
        let (up_gathered_tx, up_gathered) = watch::channel(false);
        let downstream = peer(
            &config,
            down_track.0.clone(),
            up_track.clone(),
            cancel.clone(),
            down_tx,
            down_gathered_tx,
        )
        .await?;
        let upstream_config = if proxy.is_some() {
            MediaConfig {
                bind_ip: Some("127.0.0.1".parse().unwrap()),
                ..Default::default()
            }
        } else {
            let mut config = config.clone();
            config.disable_private_remote_ips = false;
            config
        };
        let upstream = match peer(
            &upstream_config,
            up_track.0,
            down_track,
            cancel.clone(),
            up_tx.clone(),
            up_gathered_tx,
        )
        .await
        {
            Ok(peer) => peer,
            Err(error) => {
                let _ = downstream.close().await;
                return Err(error);
            }
        };
        let channel = match upstream.create_data_channel("oai-events", None).await {
            Ok(channel) => channel,
            Err(error) => {
                let _ = downstream.close().await;
                let _ = upstream.close().await;
                return Err(err(error));
            }
        };
        up_tx.send_replace(Some(channel));
        let authority = Arc::new(tokio::sync::RwLock::new(None));
        let session = Arc::new(Self {
            downstream,
            upstream,
            cancel: cancel.clone(),
            down_gathered,
            up_gathered,
            config,
            proxy,
            tunnels: tokio::sync::Mutex::new(None),
            tasks: tokio::sync::Mutex::new(Vec::new()),
            authority: authority.clone(),
        });
        session.tasks.lock().await.push(tokio::spawn(bridge(
            down_rx.clone(),
            up_rx.clone(),
            cancel.clone(),
            authority.clone(),
            true,
        )));
        session
            .tasks
            .lock()
            .await
            .push(tokio::spawn(bridge(up_rx, down_rx, cancel, authority, false)));
        Ok(session)
    }
    async fn gather(
        &self,
        pc: &Arc<dyn PeerConnection>,
        mut gathered: watch::Receiver<bool>,
    ) -> Result<String> {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !*gathered.borrow_and_update() {
                gathered
                    .changed()
                    .await
                    .map_err(|_| RuntimeError::Storage("ICE gathering ended".into()))?;
            }
            pc.local_description()
                .await
                .map(|description| description.sdp)
                .ok_or_else(|| RuntimeError::Storage("local SDP missing".into()))
        })
        .await
        .map_err(|_| RuntimeError::Storage("ICE gathering timeout".into()))?
    }
    pub async fn bind_realtime(&self, session: Arc<crate::core::coordinator::realtime::RealtimeSession>) {
        *self.authority.write().await = Some(session);
    }
    pub async fn accept_offer(&self, sdp: &str) -> Result<String> {
        self.validate_remote(sdp)?;
        let offer = RTCSessionDescription::offer(sdp.into()).map_err(err)?;
        self.downstream
            .set_remote_description(offer)
            .await
            .map_err(err)?;
        let answer = self.downstream.create_answer(None).await.map_err(err)?;
        self.downstream
            .set_local_description(answer)
            .await
            .map_err(err)?;
        self.gather(&self.downstream, self.down_gathered.clone())
            .await
    }
    pub async fn upstream_offer(&self) -> Result<String> {
        let offer = self.upstream.create_offer(None).await.map_err(err)?;
        self.upstream
            .set_local_description(offer)
            .await
            .map_err(err)?;
        self.gather(&self.upstream, self.up_gathered.clone()).await
    }
    pub async fn apply_upstream_answer(&self, sdp: &str) -> Result<()> {
        let mut tunnels = self.tunnels.lock().await;
        if tunnels.is_some() {
            return Err(RuntimeError::Invalid(
                "upstream answer already applied".into(),
            ));
        }
        if let Some((transport, proxy)) = &self.proxy {
            let offer = self
                .upstream
                .local_description()
                .await
                .ok_or_else(|| RuntimeError::Invalid("upstream offer missing".into()))?;
            let (answer, prepared) = super::tcp_proxy::prepare(
                sdp,
                &offer.sdp,
                transport.clone(),
                proxy.clone(),
                &self.cancel,
            )
            .await?;
            self.upstream
                .set_remote_description(RTCSessionDescription::answer(answer).map_err(err)?)
                .await
                .map_err(err)?;
            *tunnels = Some(prepared);
            Ok(())
        } else {
            self.upstream
                .set_remote_description(RTCSessionDescription::answer(sdp.into()).map_err(err)?)
                .await
                .map_err(err)
        }
    }
    fn validate_remote(&self, sdp: &str) -> Result<()> {
        if sdp.len() > 2 * 1024 * 1024 {
            return Err(RuntimeError::Invalid("SDP too large".into()));
        }
        if self.config.disable_private_remote_ips {
            for line in sdp.lines().filter(|line| line.starts_with("a=candidate:")) {
                let fields: Vec<_> = line.split_whitespace().collect();
                if let Some(address) = fields.get(4) {
                    let ip: IpAddr = address.parse().map_err(|_| {
                        RuntimeError::Invalid("unresolved media candidate not permitted".into())
                    })?;
                    if !is_public_ip(ip) {
                        return Err(RuntimeError::Invalid(
                            "private media candidate not permitted".into(),
                        ));
                    }
                }
            }
        }
        Ok(())
    }
    pub async fn close(&self) -> Result<()> {
        self.cancel.cancel();
        if let Some(tunnels) = self.tunnels.lock().await.take() {
            tunnels.close().await;
        }
        let down = self.downstream.close().await;
        let up = self.upstream.close().await;
        for task in self.tasks.lock().await.drain(..) {
            let _ = task.await;
        }
        down.map_err(err)?;
        up.map_err(err)
    }
}
pub fn is_public_ip(ip: IpAddr) -> bool {
    let ip = match ip {
        IpAddr::V6(ip) => ip.to_ipv4_mapped().map_or(IpAddr::V6(ip), IpAddr::V4),
        ip => ip,
    };
    match ip {
        IpAddr::V4(ip) => {
            !ip.is_private()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && !ip.is_unspecified()
                && !ip.is_multicast()
                && !ip.is_broadcast()
        }
        IpAddr::V6(ip) => {
            !ip.is_loopback()
                && !ip.is_unspecified()
                && !ip.is_unique_local()
                && !ip.is_unicast_link_local()
                && !ip.is_multicast()
        }
    }
}
async fn bridge(
    mut source: watch::Receiver<Option<Arc<dyn DataChannel>>>,
    mut destination: watch::Receiver<Option<Arc<dyn DataChannel>>>,
    cancel: CancellationToken,
    authority: Arc<tokio::sync::RwLock<Option<Arc<crate::core::coordinator::realtime::RealtimeSession>>>>,
    downstream: bool,
) {
    let operation = async {
        let source = loop {
            if let Some(channel) = source.borrow_and_update().clone() {
                break channel;
            }
            tokio::select! { biased; _ = cancel.cancelled() => return Ok(()), result = source.changed() => result.map_err(|_| ())? };
        };
        let destination = loop {
            if let Some(channel) = destination.borrow_and_update().clone() {
                break channel;
            }
            tokio::select! { biased; _ = cancel.cancelled() => return Ok(()), result = destination.changed() => result.map_err(|_| ())? };
        };
        let (sender, mut receiver) = mpsc::channel(64);
        let source_cancel = cancel.clone();
        let reader = tokio::spawn(async move {
            loop {
                tokio::select! {_=source_cancel.cancelled()=>break,event=source.poll()=>match event{Some(DataChannelEvent::OnMessage(message))=>{if message.data.len()>256*1024||sender.try_send(message).is_err(){source_cancel.cancel();break;}},Some(DataChannelEvent::OnClose)|None=>break,_=>{}}}
            }
        });
        while let Some(mut message) = tokio::select! { biased; _ = cancel.cancelled() => None, message = receiver.recv() => message } {
            let authority = authority.read().await.clone();
            let delivery = if let Some(session) = authority {
                let result = if downstream {
                    session.before_input(&message.data, &session.context()).await.map(|payload| { if let Some(payload) = payload { message.data = payload.into(); } None })
                } else { session.observe_output(&message.data).await };
                match result {
                    Ok(delivery) => delivery,
                    Err(_) => { session.cancel.cancel(); cancel.cancel(); return Err(()); }
                }
            } else { None };
            let send = async {
                destination.writable().await.map_err(|_| ())?;
                if message.is_string {
                    destination.send_text(std::str::from_utf8(&message.data).map_err(|_| ())?).await.map_err(|_| ())?;
                } else {
                    destination.send(BytesMut::from(message.data.as_ref())).await.map_err(|_| ())?;
                }
                Ok::<_, ()>(())
            };
            tokio::select! { biased; _ = cancel.cancelled() => break, result = send => result? };
            drop(delivery);
        }
        reader.abort();
        let _ = reader.await;
        Ok::<_, ()>(())
    };
    // Cancellation may interrupt delivery, never an already-started asynchronous settlement.
    if operation.await.is_err() { cancel.cancel(); }
}
