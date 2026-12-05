use bytes::Bytes;
use rtc::rtp_transceiver::rtp_sender::{
    RTCRtpCodec, RTCRtpCodecParameters, RTCRtpCodingParameters, RTCRtpEncodingParameters,
    RtpCodecKind,
};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use webrtc::{
    data_channel::{DataChannel, DataChannelEvent},
    media_stream::{
        MediaStreamTrack,
        track_local::{TrackLocal, static_rtp::TrackLocalStaticRTP},
        track_remote::{TrackRemote, TrackRemoteEvent},
    },
    peer_connection::{
        MediaEngine, PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
        RTCIceGatheringState, RTCPeerConnectionState,
    },
};
struct Handler {
    gathered: watch::Sender<bool>,
    connected: watch::Sender<bool>,
    channel: watch::Sender<Option<Arc<dyn DataChannel>>>,
    packets: mpsc::Sender<Bytes>,
}
#[async_trait::async_trait]
impl PeerConnectionEventHandler for Handler {
    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete {
            self.gathered.send_replace(true);
        }
    }
    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        if state == RTCPeerConnectionState::Connected {
            self.connected.send_replace(true);
        }
    }
    async fn on_data_channel(&self, channel: Arc<dyn DataChannel>) {
        assert_eq!(channel.label().await.unwrap(), "oai-events");
        self.channel.send_replace(Some(channel));
    }
    async fn on_track(&self, track: Arc<dyn TrackRemote>) {
        let packets = self.packets.clone();
        tokio::spawn(async move {
            while let Some(event) = track.poll().await {
                if let TrackRemoteEvent::OnRtpPacket(packet) = event {
                    packets.send(packet.payload).await.unwrap();
                }
            }
        });
    }
}
pub struct Endpoint {
    pub pc: Arc<dyn PeerConnection>,
    track: Arc<dyn TrackLocal>,
    gathered: watch::Receiver<bool>,
    connected: watch::Receiver<bool>,
    channel: watch::Receiver<Option<Arc<dyn DataChannel>>>,
    pub packets: mpsc::Receiver<Bytes>,
    ssrc: u32,
}
impl Endpoint {
    pub async fn new(ssrc: u32) -> Self {
        let codec = RTCRtpCodec {
            mime_type: "audio/opus".into(),
            clock_rate: 48000,
            channels: 2,
            sdp_fmtp_line: "minptime=10;useinbandfec=1".into(),
            rtcp_feedback: Vec::new(),
        };
        let track: Arc<dyn TrackLocal> = Arc::new(TrackLocalStaticRTP::new(MediaStreamTrack::new(
            format!("stream-{ssrc}"),
            format!("track-{ssrc}"),
            "audio".into(),
            RtpCodecKind::Audio,
            vec![RTCRtpEncodingParameters {
                rtp_coding_parameters: RTCRtpCodingParameters {
                    ssrc: Some(ssrc),
                    ..Default::default()
                },
                codec: codec.clone(),
                ..Default::default()
            }],
        )));
        let mut engine = MediaEngine::default();
        engine
            .register_codec(
                RTCRtpCodecParameters {
                    rtp_codec: codec,
                    payload_type: 111,
                    ..Default::default()
                },
                RtpCodecKind::Audio,
            )
            .unwrap();
        let (gathered_tx, gathered) = watch::channel(false);
        let (connected_tx, connected) = watch::channel(false);
        let (channel_tx, channel) = watch::channel(None);
        let (packets_tx, packets) = mpsc::channel(8);
        let settings =
            rtc::peer_connection::configuration::setting_engine::SettingEngineBuilder::default()
                .with_include_loopback_candidate(true)
                .build();
        let pc: Arc<dyn PeerConnection> = Arc::new(
            PeerConnectionBuilder::new()
                .with_media_engine(engine)
                .with_setting_engine(settings)
                .with_handler(Arc::new(Handler {
                    gathered: gathered_tx,
                    connected: connected_tx,
                    channel: channel_tx,
                    packets: packets_tx,
                }))
                .with_udp_addrs(vec!["127.0.0.1:0".to_owned()])
                .build()
                .await
                .unwrap(),
        );
        pc.add_track(track.clone()).await.unwrap();
        Self {
            pc,
            track,
            gathered,
            connected,
            channel,
            packets,
            ssrc,
        }
    }
    pub async fn gathered(&mut self) -> String {
        while !*self.gathered.borrow_and_update() {
            self.gathered.changed().await.unwrap();
        }
        self.pc.local_description().await.unwrap().sdp
    }
    pub async fn connected(&mut self) {
        while !*self.connected.borrow_and_update() {
            self.connected.changed().await.unwrap();
        }
    }
    pub async fn announced(&mut self) -> Arc<dyn DataChannel> {
        loop {
            if let Some(channel) = self.channel.borrow_and_update().clone() {
                return channel;
            }
            self.channel.changed().await.unwrap();
        }
    }
    pub async fn send_opus(&self, payload: &'static [u8]) {
        self.track
            .write_rtp(rtc::rtp::packet::Packet {
                header: rtc::rtp::header::Header {
                    version: 2,
                    payload_type: 111,
                    sequence_number: 1,
                    timestamp: 960,
                    ssrc: self.ssrc,
                    ..Default::default()
                },
                payload: Bytes::from_static(payload),
            })
            .await
            .unwrap();
    }
}
pub async fn opened(channel: &Arc<dyn DataChannel>) {
    loop {
        match channel.poll().await {
            Some(DataChannelEvent::OnOpen) => return,
            Some(_) => {}
            None => panic!("data channel closed before open"),
        }
    }
}
pub async fn message(channel: &Arc<dyn DataChannel>) -> String {
    loop {
        match channel.poll().await {
            Some(DataChannelEvent::OnMessage(message)) => {
                return String::from_utf8(message.data.to_vec()).unwrap();
            }
            Some(_) => {}
            None => panic!("data channel closed before message"),
        }
    }
}
