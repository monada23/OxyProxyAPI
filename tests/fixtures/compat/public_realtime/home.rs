use super::*;
use oxyproxy_api::home::{HomeClient, HomeConfig, lifecycle::{DrainMode, HomeRuntime}, release::ReleaseFrame, resp::{Connection, Frame}};
use std::time::Duration;
use tokio::{io::AsyncWriteExt, sync::Notify};

pub(super) struct HomePeer {
    pub client: Arc<HomeClient>,
    pub runtime: Arc<HomeRuntime>,
    pub dispatches: mpsc::UnboundedReceiver<Value>,
    pub usage: mpsc::UnboundedReceiver<Value>,
    pub releases: mpsc::UnboundedReceiver<ReleaseFrame>,
    pub draining: mpsc::UnboundedReceiver<()>,
    pub drained: Arc<Notify>,
    pub cancel: CancellationToken,
    lifetime: tokio::task::JoinHandle<oxyproxy_api::home::Result<()>>,
    stop: CancellationToken,
    peer: tokio::task::JoinHandle<()>,
}
impl HomePeer {
    pub async fn start(fixture: &mut Fixture) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = HomeConfig::new(listener.local_addr().unwrap().to_string());
        config.cluster_discovery = false;
        let client = HomeClient::new(config, Arc::new(Transport::new(Default::default()).unwrap()));
        let runtime = Arc::new(HomeRuntime::new(client.clone(), Duration::from_secs(5)));
        let (dispatch, dispatches) = mpsc::unbounded_channel();
        let (usage_send, usage) = mpsc::unbounded_channel();
        let (release, releases) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();
        let peer_stop = stop.clone();
        let base = fixture.upstream.url.clone();
        let peer = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! { _ = peer_stop.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
                let cancel = peer_stop.clone();
                let base = base.clone();
                let dispatch = dispatch.clone();
                let usage = usage_send.clone();
                let release = release.clone();
                connections.spawn(async move {
                    let mut connection = Connection::new(socket);
                    loop {
                        let frame = tokio::select! { _ = cancel.cancelled() => break, frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => break } };
                        let Frame::Array(Some(args)) = frame else { panic!("expected RESP command") };
                        let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                        let body = match args[0].as_ref() {
                            b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                            b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                            b"GET" if args[1] == "config" => Bytes::from_static(b"port: 0\nhome:\n  enabled: true\n"),
                            b"RPOP" => {
                                dispatch.send(serde_json::from_slice::<Value>(&args[1]).unwrap()).unwrap();
                                Bytes::from(json!({"selection_id":"realtime-home","user_api_key":"downstream-a","model":"gpt-live-1-codex","provider":"codex","auth_index":"home-codex","concurrency":{"accounted":true,"credential_id":"home-codex","model":"gpt-live-1-codex"},"auth":{"id":"home-codex","provider":"codex","status":"active","attributes":{"base_url":base},"metadata":{"access_token":"local-oauth"}}}).to_string())
                            }
                            b"LPUSH" if args[1] == "usage" => { usage.send(serde_json::from_slice(&args[2]).unwrap()).unwrap(); connection.stream.write_all(b":1\r\n").await.unwrap(); continue; }
                            b"LPUSH" if args[1] == "concurrency-release" => { release.send(serde_json::from_slice::<ReleaseFrame>(&args[2]).unwrap()).unwrap(); connection.stream.write_all(b":1\r\n").await.unwrap(); continue; }
                            _ => panic!("unexpected Home command {args:?}"),
                        };
                        let mut wire = format!("${}\r\n", body.len()).into_bytes();
                        wire.extend_from_slice(&body); wire.extend_from_slice(b"\r\n");
                        connection.stream.write_all(&wire).await.unwrap();
                    }
                });
            }
            connections.abort_all();
            while let Some(result) = connections.join_next().await { assert!(result.is_ok() || result.unwrap_err().is_cancelled()); }
        });
        let home_config = Arc::new(Config::parse_yaml(b"port: 0\nhome:\n  enabled: true\n").unwrap());
        fixture.public.coordinator.set_config(home_config.clone());
        *fixture.public.config.write().unwrap() = home_config;
        fixture.public = Arc::new(PublicState { coordinator: fixture.public.coordinator.clone(), logger: fixture.public.logger.clone(), config: fixture.public.config.clone(), catalogs: fixture.public.catalogs.clone(), home: Some(runtime.clone()), plugins: fixture.public.plugins.clone() });
        fixture.app = routes(fixture.public.clone());
        let coordinator = fixture.public.coordinator.clone();
        let releases_ref = runtime.releases.clone();
        let mut ready = runtime.subscribe();
        let running = runtime.clone();
        let cancel = CancellationToken::new();
        let stopped = cancel.clone();
        let (drain, draining) = mpsc::unbounded_channel();
        let drained = Arc::new(Notify::new());
        let finish = drained.clone();
        let lifetime = tokio::spawn(async move {
            running.run(stopped, move |client, _| { coordinator.set_home(client, releases_ref.clone()); async { Ok(()) } }, move |_, mode| {
                let drain = drain.clone(); let finish = finish.clone();
                async move { assert_eq!(mode, DrainMode::Executions); drain.send(()).unwrap(); finish.notified().await; Ok(()) }
            }).await
        });
        while ready.borrow_and_update().is_none() { ready.changed().await.unwrap(); }
        Self { client, runtime, dispatches, usage, releases, draining, drained, cancel, lifetime, stop, peer }
    }
    pub async fn close(mut self) {
        if !self.cancel.is_cancelled() { self.cancel.cancel(); self.draining.recv().await.unwrap(); self.drained.notify_one(); }
        self.lifetime.await.unwrap().unwrap();
        self.stop.cancel(); self.peer.await.unwrap();
    }
}
