use super::*;
use lifecycle::{DrainMode, HomeRuntime};
use std::collections::VecDeque;
use tokio::{io::AsyncWriteExt, net::TcpListener, sync::mpsc};

const ACK: &[u8] = b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n";

struct Subscriber {
    args: Vec<Bytes>,
    send: mpsc::UnboundedSender<Vec<u8>>,
}

async fn peer(
    config: &'static [u8],
    errors: Vec<Option<&'static str>>,
) -> (
    Arc<HomeClient>,
    mpsc::UnboundedReceiver<Subscriber>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut settings = HomeConfig::new(listener.local_addr().unwrap().to_string());
    settings.cluster_discovery = false;
    let client = HomeClient::new(
        settings,
        Arc::new(Transport::new(Default::default()).unwrap()),
    );
    let (subscriptions, received) = mpsc::unbounded_channel();
    let errors = Arc::new(Mutex::new(VecDeque::from(errors)));
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let task = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! {
                _ = stopped.cancelled() => break,
                result = listener.accept() => result.unwrap().0,
            };
            let subscriptions = subscriptions.clone();
            let errors = errors.clone();
            let stopped = stopped.clone();
            connections.spawn(async move {
                let mut connection = Connection::new(socket);
                loop {
                    let frame = tokio::select! {
                        _ = stopped.cancelled() => return,
                        result = connection.receive() => match result { Ok(frame) => frame, Err(_) => return },
                    };
                    let Frame::Array(Some(args)) = frame else { panic!("expected command") };
                    let args: Vec<_> = args.into_iter().map(|value| value.bytes().unwrap().unwrap()).collect();
                    match args[0].as_ref() {
                        b"GET" => connection.stream.write_all(&bulk(config)).await.unwrap(),
                        b"PING" => connection.stream.write_all(b"+PONG\r\n").await.unwrap(),
                        b"CLUSTER" => {
                            assert_eq!(args[1], "BALANCE");
                            assert_eq!(args[2], "CLAIM");
                            connection.stream.write_all(&bulk(br#"{"ok":true}"#)).await.unwrap();
                        }
                        b"SUBSCRIBE" => {
                            let error = errors.lock().unwrap().pop_front().flatten();
                            let (send, mut updates) = mpsc::unbounded_channel();
                            if let Some(error) = error {
                                connection.stream.write_all(format!("-{error}\r\n").as_bytes()).await.unwrap();
                                subscriptions.send(Subscriber { args, send }).unwrap();
                                return;
                            }
                            connection.stream.write_all(ACK).await.unwrap();
                            subscriptions.send(Subscriber { args, send }).unwrap();
                            loop {
                                let update = tokio::select! {
                                    _ = stopped.cancelled() => return,
                                    update = updates.recv() => update,
                                };
                                let Some(update) = update else { return };
                                if update.is_empty() { return; }
                                connection.stream.write_all(&update).await.unwrap();
                            }
                        }
                        _ => panic!("unexpected command {args:?}"),
                    }
                }
            });
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    });
    (client, received, stop, task)
}

fn bulk(bytes: &[u8]) -> Vec<u8> {
    let mut wire = format!("${}\r\n", bytes.len()).into_bytes();
    wire.extend_from_slice(bytes);
    wire.extend_from_slice(b"\r\n");
    wire
}

fn update(bytes: &[u8]) -> Vec<u8> {
    let mut wire = b"*3\r\n$7\r\nmessage\r\n$6\r\nconfig\r\n".to_vec();
    wire.extend(bulk(bytes));
    wire
}

#[test]
fn lifecycle_validation_preserves_last_valid_snapshot_and_fixture_overrides() {
    let mut config = HomeConfig::new("127.0.0.1:1".into());
    config.lifecycle_revision = 4;
    config.heartbeat_timeout = Duration::from_millis(90);
    let client = HomeClient::new(
        config,
        Arc::new(Transport::new(Default::default()).unwrap()),
    );
    client.update_capabilities(b"port: 8317\n").unwrap();
    assert_eq!(client.lifecycle_settings().revision, 4);
    assert_eq!(
        client.lifecycle_settings().heartbeat_timeout,
        Duration::from_millis(90)
    );
    assert_eq!(
        client.lifecycle_settings().cancel_bound,
        Duration::from_secs(5)
    );
    for fields in [
        "lifecycle-config-revision: 0",
        "lifecycle-config-revision: -1",
        "observation-barrier-revision: -1",
        "cpa-heartbeat-timeout: 0s",
        "cpa-cancel-bound: -1s",
        "reclaim-grace: 0s",
        "cleanup-interval: 0s",
        "release-flush-interval: 0s",
        "release-max-backoff: 1ns",
        "busy-retry-min: 1ns",
        "busy-retry-max: 1ms",
        "max-limit: 0",
    ] {
        assert!(
            client
                .update_capabilities(format!("credential-concurrency: {{{fields}}}\n").as_bytes())
                .is_err(),
            "{fields}"
        );
        assert_eq!(client.lifecycle_settings().revision, 4);
        assert_eq!(
            client.lifecycle_settings().heartbeat_timeout,
            Duration::from_millis(90)
        );
    }
    client.update_capabilities(b"config-version: 8\ncredentials:\n  concurrency:\n    lifecycle-config-revision: 8\n    cpa-heartbeat-timeout: 4s\n").unwrap();
    let next = client.new_lifetime(None);
    assert_eq!(next.lifecycle_settings().revision, 8);
    assert!(client.shares_execution_lifetime(&next));
}

#[tokio::test]
async fn subscription_uses_config_revision_and_refreshes_deadline_without_renewing_heartbeat() {
    let (client, mut subscriptions, stop, peer) = peer(
        b"credential-concurrency: {lifecycle-config-revision: 7, cpa-heartbeat-timeout: 10s}\n",
        vec![],
    )
    .await;
    let (applied, mut applications) = mpsc::unbounded_channel();
    let (ready, ready_rx) = tokio::sync::oneshot::channel();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(client.clone().run_subscription(
        cancel,
        move |bytes| {
            applied.send(bytes).unwrap();
            async { Ok(()) }
        },
        || {
            ready.send(()).unwrap();
        },
    ));
    ready_rx.await.unwrap();
    let subscriber = subscriptions.recv().await.unwrap();
    assert_eq!(subscriber.args[2], "7");
    assert_eq!(subscriber.args[3].as_ref(), client.instance_id.as_bytes());
    applications.recv().await.unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::time::resume();
    subscriber.send.send(update(b"credential-concurrency: {lifecycle-config-revision: 8, cpa-heartbeat-timeout: 3s, cpa-cancel-bound: 500ms, release-flush-interval: 20ms, release-max-backoff: 80ms}\n")).unwrap();
    applications.recv().await.unwrap();
    assert_eq!(client.lifecycle_settings().revision, 8);
    assert_eq!(
        client.lifecycle_settings().cancel_bound,
        Duration::from_millis(500)
    );
    assert!(client.heartbeat_ok());
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::resume();
    assert!(task.await.unwrap().is_err());
    assert!(!client.heartbeat_ok());
    assert!(client.dispatch_fenced.load(Ordering::Acquire));
    stop.cancel();
    peer.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn subscription_errors_recover_takeover_and_legacy_membership() {
    for error in [
        "ERR membership_takeover_unavailable",
        "ERR wrong number of arguments for 'subscribe' command",
    ] {
        let (client, mut subscriptions, stop, peer) = peer(
            b"credential-concurrency: {lifecycle-config-revision: 7}\n",
            vec![None, Some(error), None],
        )
        .await;
        let runtime = Arc::new(HomeRuntime::new(client.clone()));
        let cancellation = CancellationToken::new();
        let cancel = cancellation.clone();
        let runner = runtime.clone();
        let (drained, mut drains) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            runner
                .run(
                    cancel,
                    |_, _| async { Ok(()) },
                    move |client, mode| {
                        let drained = drained.clone();
                        async move {
                            if mode == DrainMode::Executions {
                                client.cancel_executions().await;
                            }
                            drained.send(mode).unwrap();
                            Ok(())
                        }
                    },
                )
                .await
        });
        let mut ready = runtime.subscribe();
        while ready.borrow().is_none() {
            ready.changed().await.unwrap();
        }
        let first = subscriptions.recv().await.unwrap();
        first.send.send(Vec::new()).unwrap();
        let rejected = subscriptions.recv().await.unwrap();
        assert_eq!(rejected.args[3], "takeover");
        let recovered = subscriptions.recv().await.unwrap();
        assert_eq!(drains.recv().await.unwrap(), DrainMode::Pending);
        assert_eq!(drains.recv().await.unwrap(), DrainMode::Pending);
        assert_eq!(drains.recv().await.unwrap(), DrainMode::Executions);
        assert_eq!(recovered.args[2], "7");
        if error.contains("arguments") {
            assert_eq!(recovered.args.len(), 3);
        } else {
            assert_eq!(recovered.args.len(), 4);
            assert_eq!(recovered.args[3].as_ref(), client.instance_id.as_bytes());
        }
        while ready.borrow().is_none() {
            ready.changed().await.unwrap();
        }
        let current = runtime.current().unwrap();
        assert!(!client.shares_execution_lifetime(&current));
        cancellation.cancel();
        task.await.unwrap().unwrap();
        stop.cancel();
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn runtime_drain_uses_refreshed_home_cancel_bound() {
    let (client, mut subscriptions, stop, peer) = peer(b"port: 8317\n", vec![]).await;
    let runtime = Arc::new(HomeRuntime::new(client));
    let cancellation = CancellationToken::new();
    let cancel = cancellation.clone();
    let runner = runtime.clone();
    let (applied, mut applications) = mpsc::unbounded_channel();
    let (draining, draining_rx) = tokio::sync::oneshot::channel();
    let mut draining = Some(draining);
    let task = tokio::spawn(async move {
        runner
            .run(
                cancel,
                move |_, _| {
                    applied.send(()).unwrap();
                    async { Ok(()) }
                },
                move |_, mode| {
                    let draining = if mode == DrainMode::Executions {
                        draining.take()
                    } else {
                        None
                    };
                    async move {
                        if let Some(draining) = draining {
                            draining.send(()).unwrap();
                            std::future::pending::<()>().await;
                        }
                        Ok(())
                    }
                },
            )
            .await
    });
    let mut ready = runtime.subscribe();
    while ready.borrow().is_none() {
        ready.changed().await.unwrap();
    }
    applications.recv().await.unwrap();
    let subscriber = subscriptions.recv().await.unwrap();
    subscriber
        .send
        .send(update(
            b"credential-concurrency: {cpa-cancel-bound: 50ms}\n",
        ))
        .unwrap();
    applications.recv().await.unwrap();
    cancellation.cancel();
    draining_rx.await.unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(50)).await;
    tokio::time::resume();
    assert!(matches!(task.await.unwrap(), Err(HomeError::Timeout)));
    stop.cancel();
    peer.await.unwrap();
}

#[tokio::test]
async fn rebalance_pending_drain_failure_closes_source_and_joins_release_worker() {
    for times_out in [true, false] {
        let (client, mut subscriptions, stop, source_peer) = peer(
            b"credential-concurrency: {cpa-cancel-bound: 50ms}\n",
            vec![],
        )
        .await;
        let (target, _, target_stop, target_peer) = peer(b"port: 8317\n", vec![]).await;
        client.cluster.lock().unwrap().registered = true;
        let runtime = Arc::new(HomeRuntime::new(client.clone()));
        let runner = runtime.clone();
        let (draining, mut drains) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            runner
                .run(
                    CancellationToken::new(),
                    |_, _| async { Ok(()) },
                    move |client, mode| {
                        if times_out {
                            tokio::time::pause();
                        }
                        let draining = draining.clone();
                        async move {
                            assert_eq!(mode, DrainMode::Pending);
                            draining.send(()).unwrap();
                            if !times_out {
                                return Err(HomeError::Protocol("pending drain failed".into()));
                            }
                            client.wait_pending().await;
                            Ok(())
                        }
                    },
                )
                .await
        });
        let mut ready = runtime.subscribe();
        while ready.borrow().is_none() {
            ready.changed().await.unwrap();
        }
        let pending = client.pending_dispatch();
        let subscriber = subscriptions.recv().await.unwrap();
        let address: std::net::SocketAddr = target.config.authority.parse().unwrap();
        let instruction = serde_json::to_vec(&cluster::RebalanceInstruction {
            id: "planned-rebalance".into(),
            term: 1,
            target: cluster::ClusterNode {
                ip: address.ip().to_string(),
                port: address.port(),
                ..Default::default()
            },
        })
        .unwrap();
        let mut message = b"*3\r\n$7\r\nmessage\r\n$9\r\nrebalance\r\n".to_vec();
        message.extend(bulk(&instruction));
        subscriber.send.send(message).unwrap();
        drains.recv().await.unwrap();
        let result = if times_out {
            tokio::time::advance(Duration::from_millis(49)).await;
            assert!(!task.is_finished());
            tokio::time::advance(Duration::from_millis(1)).await;
            let result = tokio::time::timeout(Duration::from_millis(1), task)
                .await
                .expect("rebalance cleanup must retain the short Home cancel bound")
                .unwrap();
            tokio::time::resume();
            result
        } else {
            task.await.unwrap()
        };
        if times_out {
            assert!(matches!(result, Err(HomeError::Timeout)));
        } else {
            assert!(
                matches!(result, Err(HomeError::Protocol(message)) if message == "pending drain failed")
            );
        }
        assert!(client.close.is_cancelled(), "source lifetime must close");
        assert!(runtime.current().is_none());
        assert_eq!(
            Arc::strong_count(&runtime.releases),
            1,
            "the source release worker must terminate before returning"
        );
        drop(pending);
        client.wait_pending().await;
        stop.cancel();
        target_stop.cancel();
        source_peer.await.unwrap();
        target_peer.await.unwrap();
    }
}

#[tokio::test]
async fn dispatch_preflight_settles_pending_ownership_when_request_or_lifetime_ends() {
    for close_lifetime in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = HomeConfig::new(listener.local_addr().unwrap().to_string());
        config.operation_timeout = Duration::from_secs(30);
        let client = HomeClient::new(
            config,
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        let (ping, received) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut connection = Connection::new(socket);
            let frame = connection.receive().await.unwrap();
            assert!(
                matches!(frame, Frame::Array(Some(ref values)) if values[0].clone().bytes().unwrap().unwrap() == b"PING"[..])
            );
            ping.send(()).unwrap();
            connection.receive().await
        });
        let cancel = CancellationToken::new();
        let request_cancel = cancel.clone();
        let dispatching = client.clone();
        let dispatch = tokio::spawn(async move {
            let _pending = dispatching.pending_dispatch();
            dispatching
                .dispatch(&DispatchRequest::new("fixture".into()), &request_cancel)
                .await
        });
        received.await.unwrap();
        tokio::time::pause();
        if close_lifetime {
            client.close();
        } else {
            cancel.cancel();
        }
        let result = tokio::time::timeout(Duration::from_millis(50), dispatch)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            (close_lifetime, result),
            (true, Err(HomeError::Fenced)) | (false, Err(HomeError::Cancelled))
        ));
        client.wait_pending().await;
        tokio::time::resume();
        assert!(peer.await.unwrap().is_err());
    }
}
