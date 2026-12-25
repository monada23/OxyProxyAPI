use super::*;
use oxyproxy_api::home::{
    HomeClient, HomeConfig,
    lifecycle::{DrainMode, HomeRuntime},
    release::ReleaseFrame,
    resp::{Connection, Frame},
};
use oxyproxy_api::runtime::{
    assembly::{Application, ApplicationOptions},
    backends::BackendConfig,
};
use std::sync::atomic::{AtomicBool, Ordering};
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
    lifetime: Option<tokio::task::JoinHandle<oxyproxy_api::home::Result<()>>>,
    application: Option<Arc<Application>>,
    hold_release_acks: Arc<AtomicBool>,
    pub release_acks: Arc<Semaphore>,
    stop: CancellationToken,
    peer: tokio::task::JoinHandle<()>,
}
impl HomePeer {
    pub async fn start(fixture: &mut Fixture) -> Self {
        Self::start_inner(fixture, None).await
    }
    pub async fn start_application(fixture: &mut Fixture, steering: bool) -> Self {
        Self::start_inner(fixture, Some(steering)).await
    }
    async fn start_inner(fixture: &mut Fixture, steering: Option<bool>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = HomeConfig::new(listener.local_addr().unwrap().to_string());
        config.cluster_discovery = false;
        config.lifecycle_revision = 1;
        let mut client = HomeClient::new(
            config,
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        let mut runtime = Arc::new(HomeRuntime::new(client.clone()));
        let (dispatch, dispatches) = mpsc::unbounded_channel();
        let (usage_send, usage) = mpsc::unbounded_channel();
        let (release, releases) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();
        let peer_stop = stop.clone();
        let base = fixture.upstream.url.clone();
        let raw_config = Bytes::from(format!(
            "port: 0\nhome:\n  enabled: true\ncredential-concurrency:\n  lifecycle-config-revision: 1\ncodex:\n  response-steering: {}\n",
            steering.unwrap_or(false)
        ));
        let peer_config = raw_config.clone();
        let hold_release_acks = Arc::new(AtomicBool::new(false));
        let peer_hold = hold_release_acks.clone();
        let release_acks = Arc::new(Semaphore::new(0));
        let peer_acks = release_acks.clone();
        let baselines = Arc::new(std::sync::Mutex::new(std::collections::HashMap::<
            Bytes,
            Bytes,
        >::new()));
        let peer = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! { _ = peer_stop.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
                let cancel = peer_stop.clone();
                let base = base.clone();
                let dispatch = dispatch.clone();
                let usage = usage_send.clone();
                let release = release.clone();
                let raw_config = peer_config.clone();
                let hold = peer_hold.clone();
                let acks = peer_acks.clone();
                let baselines = baselines.clone();
                connections.spawn(async move {
                    let mut connection = Connection::new(socket);
                    loop {
                        let frame = tokio::select! { _ = cancel.cancelled() => break, frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => break } };
                        let Frame::Array(Some(args)) = frame else { panic!("expected RESP command") };
                        let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                        let body = match args[0].as_ref() {
                            b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                            b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                            b"GET" if args[1] == "config" => raw_config.clone(),
                            b"GET" if args[1] == "plugin-tasks" => { connection.stream.write_all(b"$-1\r\n").await.unwrap(); continue; }
                            b"SET" => {
                                let inserted = {
                                    let mut baselines = baselines.lock().unwrap();
                                    if baselines.contains_key(&args[1]) {
                                        false
                                    } else {
                                        baselines.insert(args[1].clone(), args[2].clone());
                                        true
                                    }
                                };
                                connection.stream.write_all(if inserted { b"+OK\r\n" } else { b"$-1\r\n" }).await.unwrap();
                                continue;
                            }
                            b"GET" => baselines.lock().unwrap().get(&args[1]).cloned().unwrap(),
                            b"RPUSH" if args[1] == "plugin-status" => { connection.stream.write_all(b":1\r\n").await.unwrap(); continue; }
                            b"RPOP" => {
                                dispatch.send(serde_json::from_slice::<Value>(&args[1]).unwrap()).unwrap();
                                Bytes::from(json!({"selection_id":"realtime-home","user_api_key":"downstream-a","model":"gpt-live-1-codex","provider":"codex","auth_index":"home-codex","concurrency":{"accounted":true,"credential_id":"home-codex","model":"gpt-live-1-codex"},"auth":{"id":"home-codex","provider":"codex","status":"active","attributes":{"base_url":base,"websockets":"true"},"metadata":{"access_token":"local-oauth"}}}).to_string())
                            }
                            b"LPUSH" if args[1] == "usage" => { usage.send(serde_json::from_slice(&args[2]).unwrap()).unwrap(); connection.stream.write_all(b":1\r\n").await.unwrap(); continue; }
                            b"LPUSH" if args[1] == "concurrency-release" => {
                                release.send(serde_json::from_slice::<ReleaseFrame>(&args[2]).unwrap()).unwrap();
                                if hold.load(Ordering::Acquire) {
                                    tokio::select! { _ = cancel.cancelled() => return, permit = acks.acquire() => permit.unwrap().forget() }
                                }
                                connection.stream.write_all(b":1\r\n").await.unwrap(); continue;
                            }
                            _ => panic!("unexpected Home command {args:?}"),
                        };
                        let mut wire = format!("${}\r\n", body.len()).into_bytes();
                        wire.extend_from_slice(&body); wire.extend_from_slice(b"\r\n");
                        connection.stream.write_all(&wire).await.unwrap();
                    }
                });
            }
            connections.abort_all();
            while let Some(result) = connections.join_next().await {
                assert!(result.is_ok() || result.unwrap_err().is_cancelled());
            }
        });
        let application = if steering.is_some() {
            let node = Config::parse_yaml(
                serde_json::to_string(&json!({
                    "port":0, "auth-dir":fixture.directory.path(), "home":{"enabled":true},
                    "plugins":{"enabled":false,"dir":fixture.directory.path().join("plugins")}
                }))
                .unwrap()
                .as_bytes(),
            )
            .unwrap();
            let app = Application::open(
                node,
                BackendConfig::Home,
                ApplicationOptions {
                    home: Some(client.config.clone()),
                    home_initial_config: Some(raw_config),
                    local_model: true,
                    log_directory: Some(fixture.directory.path().join("home-logs")),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            runtime = app.home.clone().unwrap();
            let mut ready = runtime.subscribe();
            while ready.borrow_and_update().is_none() {
                ready.changed().await.unwrap();
            }
            client = runtime.current().unwrap();
            while app.coordinator.execution_authority(Some(&client)).is_err() {
                tokio::task::yield_now().await;
            }
            fixture.public = Arc::new(PublicState {
                coordinator: app.coordinator.clone(),
                logger: app.logger.clone(),
                config: app.config.clone(),
                catalogs: app.catalogs.clone(),
                home: Some(runtime.clone()),
                plugins: app.plugins.clone(),
            });
            Some(app)
        } else {
            None
        };
        if application.is_none() {
            let home_config =
                Arc::new(Config::parse_yaml(b"port: 0\nhome:\n  enabled: true\n").unwrap());
            fixture.public.coordinator.set_config(home_config.clone());
            *fixture.public.config.write().unwrap() = home_config;
        }
        fixture.public = Arc::new(PublicState {
            coordinator: fixture.public.coordinator.clone(),
            logger: fixture.public.logger.clone(),
            config: fixture.public.config.clone(),
            catalogs: fixture.public.catalogs.clone(),
            home: Some(runtime.clone()),
            plugins: fixture.public.plugins.clone(),
        });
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
        let lifetime = application.is_none().then(|| {
            tokio::spawn(async move {
                running
                    .run(
                        stopped,
                        move |client, _| {
                            coordinator.set_home(client, releases_ref.clone());
                            async { Ok(()) }
                        },
                        move |_, mode| {
                            let drain = drain.clone();
                            let finish = finish.clone();
                            async move {
                                if mode == DrainMode::Pending {
                                    return Ok(());
                                }
                                drain.send(()).unwrap();
                                finish.notified().await;
                                Ok(())
                            }
                        },
                    )
                    .await
            })
        });
        if application.is_none() {
            while ready.borrow_and_update().is_none() {
                ready.changed().await.unwrap();
            }
        }
        Self {
            client,
            runtime,
            dispatches,
            usage,
            releases,
            draining,
            drained,
            cancel,
            lifetime,
            application,
            hold_release_acks,
            release_acks,
            stop,
            peer,
        }
    }
    pub fn pause_release_acks(&self) {
        self.hold_release_acks.store(true, Ordering::Release);
    }
    pub async fn reconnect(&mut self) {
        let previous = self.runtime.current().unwrap();
        let mut ready = self.runtime.subscribe();
        previous.close();
        loop {
            ready.changed().await.unwrap();
            let published = ready.borrow_and_update().clone();
            if let Some(client) = published
                && !Arc::ptr_eq(&client, &previous)
            {
                assert!(!previous.heartbeat_ok());
                self.client = client;
                if let Some(app) = &self.application {
                    while app
                        .coordinator
                        .execution_authority(Some(&self.client))
                        .is_err()
                    {
                        tokio::task::yield_now().await;
                    }
                }
                return;
            }
        }
    }
    pub async fn replace_publication(
        &self,
        fixture: &Fixture,
    ) -> (
        CancellationToken,
        tokio::task::JoinHandle<oxyproxy_api::home::Result<()>>,
    ) {
        let client = HomeClient::new(
            self.client.config.clone(),
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let (send, ready) = tokio::sync::oneshot::channel();
        let coordinator = fixture.public.coordinator.clone();
        let releases = self.runtime.releases.clone();
        let task = tokio::spawn(async move {
            let published = client.clone();
            client
                .run_subscription(
                    stop,
                    |_| async { Ok(()) },
                    move || {
                        coordinator.set_home(published, releases);
                        send.send(()).unwrap();
                    },
                )
                .await
        });
        ready.await.unwrap();
        (cancel, task)
    }
    pub async fn close(mut self) {
        if let Some(app) = self.application.take() {
            app.shutdown().await.unwrap();
        } else {
            if !self.cancel.is_cancelled() {
                self.cancel.cancel();
                self.draining.recv().await.unwrap();
                self.drained.notify_one();
            }
            self.lifetime.take().unwrap().await.unwrap().unwrap();
        }
        self.stop.cancel();
        self.peer.await.unwrap();
    }
}
