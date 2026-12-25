use bytes::{Bytes, BytesMut};
use oxyproxy_api::{
    config::Config,
    home::{
        HomeClient, HomeConfig,
        lifecycle::HomeRuntime,
        resp::{Connection, Frame},
    },
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
    },
    transport::Transport,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    io::{Cursor, Write},
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
fn write_loopback_certificate(root: &std::path::Path) {
    use btls::{
        asn1::Asn1Time,
        bn::BigNum,
        hash::MessageDigest,
        pkey::PKey,
        rsa::Rsa,
        x509::{
            X509, X509NameBuilder,
            extension::{BasicConstraints, SubjectAlternativeName},
        },
    };

    let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("CN", "localhost").unwrap();
    let name = name.build();
    let mut cert = X509::builder().unwrap();
    cert.set_version(2).unwrap();
    cert.set_serial_number(&BigNum::from_u32(1).unwrap().to_asn1_integer().unwrap())
        .unwrap();
    cert.set_subject_name(&name).unwrap();
    cert.set_issuer_name(&name).unwrap();
    cert.set_pubkey(&key).unwrap();
    cert.set_not_before(&Asn1Time::days_from_now(0).unwrap())
        .unwrap();
    cert.set_not_after(&Asn1Time::days_from_now(1).unwrap())
        .unwrap();
    cert.append_extension(&BasicConstraints::new().critical().ca().build().unwrap())
        .unwrap();
    cert.append_extension(
        &SubjectAlternativeName::new()
            .dns("localhost")
            .build(&cert.x509v3_context(None, None))
            .unwrap(),
    )
    .unwrap();
    cert.sign(&key, MessageDigest::sha256()).unwrap();
    let cert = cert.build();
    std::fs::write(root.join("ca.pem"), cert.to_pem().unwrap()).unwrap();
    std::fs::write(
        root.join("key.pem"),
        key.private_key_to_pem_pkcs8().unwrap(),
    )
    .unwrap();
}
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;

async fn bulk(stream: &mut tokio::net::TcpStream, bytes: &[u8]) {
    stream
        .write_all(format!("${}\r\n", bytes.len()).as_bytes())
        .await
        .unwrap();
    stream.write_all(bytes).await.unwrap();
    stream.write_all(b"\r\n").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn installs_native_package_reports_load_and_acknowledges_delete_by_status() {
    use btls::{
        pkey::PKey,
        ssl::{Ssl, SslAcceptor, SslMethod},
        x509::X509,
    };
    let trust_root = if let Some(root) = std::env::var_os("OXY_HOME_PLUGIN_ROOT") {
        std::path::PathBuf::from(root)
    } else {
        let root = tempfile::tempdir().unwrap();
        write_loopback_certificate(root.path());
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "installs_native_package_reports_load_and_acknowledges_delete_by_status",
                "--nocapture",
            ])
            .env("OXY_HOME_PLUGIN_ROOT", root.path())
            .env("SSL_CERT_FILE", root.path().join("ca.pem"))
            .env_remove("SSL_CERT_DIR")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };
    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("packages");
    let forbidden = directory.path().join("no-local-authority");
    let (os, arch, ext) = (
        if cfg!(target_os = "macos") {
            "darwin"
        } else {
            std::env::consts::OS
        },
        match std::env::consts::ARCH {
            "aarch64" => "arm64",
            "x86_64" => "amd64",
            v => v,
        },
        if cfg!(target_os = "macos") {
            "dylib"
        } else if cfg!(windows) {
            "dll"
        } else {
            "so"
        },
    );
    let library = directory.path().join(format!("fixture.{ext}"));
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/compat/home_plugins/native.c")
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    zip.start_file(
        format!("fixture.{ext}"),
        zip::write::SimpleFileOptions::default().unix_permissions(0o755),
    )
    .unwrap();
    zip.write_all(&std::fs::read(library).unwrap()).unwrap();
    let archive = Arc::new(zip.finish().unwrap().into_inner());
    let hash = format!("{:x}", Sha256::digest(archive.as_slice()));
    let cert = X509::from_pem(&std::fs::read(trust_root.join("ca.pem")).unwrap()).unwrap();
    let key =
        PKey::private_key_from_pem(&std::fs::read(trust_root.join("key.pem")).unwrap()).unwrap();
    let mut acceptor = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls()).unwrap();
    acceptor.set_certificate(&cert).unwrap();
    acceptor.set_private_key(&key).unwrap();
    let acceptor = Arc::new(acceptor.build());
    let tls = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "https://localhost:{}/fixture.zip",
        tls.local_addr().unwrap().port()
    );
    let downloads = Arc::new(AtomicUsize::new(0));
    let count = downloads.clone();
    let bytes = archive.clone();
    let tls_task = tokio::spawn(async move {
        loop {
            let (socket, _) = tls.accept().await.unwrap();
            let ssl = Ssl::new(acceptor.context()).unwrap();
            let mut stream = tokio_btls::SslStream::new(ssl, socket).unwrap();
            std::pin::Pin::new(&mut stream).accept().await.unwrap();
            let mut input = BytesMut::new();
            while !input.windows(4).any(|v| v == b"\r\n\r\n") {
                if stream.read_buf(&mut input).await.unwrap() == 0 {
                    return;
                }
            }
            count.fetch_add(1, Ordering::SeqCst);
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        bytes.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            stream.write_all(&bytes).await.unwrap();
        }
    });
    let remote = json!({"plugins":{"enabled":true,"dir":cache,"auth-revision":1,"configs":{"fixture":{"enabled":true,"store":{"version":"1.0.0"}}}}});
    let config = Arc::new(Mutex::new(remote));
    let tasks = Arc::new(Mutex::new(Vec::<Value>::new()));
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let (reports, mut report_rx) = mpsc::unbounded_channel();
    let (updates, mut update_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = peer_listener.local_addr().unwrap().to_string();
    let peer_stop = CancellationToken::new();
    let stop = peer_stop.clone();
    let snapshot = config.clone();
    let pending = tasks.clone();
    let syncs = requests.clone();
    let response = json!({"schema_version":1,"expires_at":"2099-01-01T00:00:00Z","items":[{"manifest":{"schema_version":2,"id":"fixture","version":"1.0.0","install":{"type":"direct","artifacts":[{"goos":os,"goarch":arch,"url":url,"sha256":hash,"size":archive.len()}]}}}]});
    let (subscription, mut subscriber) = mpsc::unbounded_channel();
    let peer = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! {_=stop.cancelled()=>break,socket=peer_listener.accept()=>socket.unwrap().0};
            let snapshot = snapshot.clone();
            let tasks = pending.clone();
            let reports = reports.clone();
            let response = response.clone();
            let syncs = syncs.clone();
            let subscriber = subscription.clone();
            let stop = stop.clone();
            connections.spawn(async move {let mut connection=Connection::new(socket);loop{let frame=tokio::select!{_=stop.cancelled()=>return,frame=connection.receive()=>match frame{Ok(frame)=>frame,Err(_)=>return}};let Frame::Array(Some(args))=frame else{panic!()};let args:Vec<_>=args.into_iter().map(|v|v.bytes().unwrap().unwrap()).collect();match(args[0].as_ref(),args.get(1).map(Bytes::as_ref)){
        (b"PING",_)=>connection.stream.write_all(b"+PONG\r\n").await.unwrap(),
        (b"GET",Some(b"config"))=>{let bytes=serde_json::to_vec(&*snapshot.lock().unwrap()).unwrap();bulk(&mut connection.stream,&bytes).await;},
        (b"GET",Some(b"plugin-sync"))=>{syncs.lock().unwrap().push(serde_json::from_slice(&args[2]).unwrap());let mut response=response.clone();if snapshot.lock().unwrap()["plugins"]["configs"]["fixture"]["enabled"]==false{response["items"]=json!([]);}bulk(&mut connection.stream,&serde_json::to_vec(&response).unwrap()).await;},
        (b"GET",Some(b"plugin-tasks"))=>{let bytes=serde_json::to_vec(&*tasks.lock().unwrap()).unwrap();bulk(&mut connection.stream,&bytes).await;},
        (b"RPUSH",Some(b"plugin-status"))=>{let report:Value=serde_json::from_slice(&args[2]).unwrap();if report["task"]=="plugin-delete"{tasks.lock().unwrap().clear();}reports.send(report).unwrap();connection.stream.write_all(b":1\r\n").await.unwrap();},
        (b"SUBSCRIBE",_)=>{connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap();subscriber.send(connection.stream).unwrap();return;},
        _=>panic!("unexpected Home request {args:?}"),
    }}});
        }
        stop.cancelled().await;
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    });
    let pump = tokio::spawn(async move {
        let mut stream = subscriber.recv().await.unwrap();
        while let Some(bytes) = update_rx.recv().await {
            let mut frame = b"*3\r\n$7\r\nmessage\r\n$6\r\nconfig\r\n".to_vec();
            frame.extend_from_slice(format!("${}\r\n", bytes.len()).as_bytes());
            frame.extend(bytes);
            frame.extend_from_slice(b"\r\n");
            stream.write_all(&frame).await.unwrap();
        }
    });
    let node = Config::parse_yaml(
        serde_json::to_vec(
            &json!({"auth-dir":forbidden,"home":{"enabled":true,"node-id":"node-a"}}),
        )
        .unwrap()
        .as_slice(),
    )
    .unwrap();
    let mut settings = HomeConfig::new(authority);
    settings.cluster_discovery = false;
    let app = Application::open(
        node,
        BackendConfig::Home,
        ApplicationOptions {
            home: Some(settings),
            log_directory: Some(forbidden.join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let report = report_rx.recv().await.unwrap();
    assert_eq!(report["task"], "plugin-sync");
    assert_eq!(report["phase"], "load");
    assert_eq!(report["plugins"][0]["load_status"], "loaded");
    assert_eq!(report["node_id"], "node-a");
    assert_eq!(downloads.load(Ordering::SeqCst), 1);
    assert_eq!(
        requests.lock().unwrap()[0],
        json!({"schema_version":1,"goos":os,"goarch":arch})
    );
    assert!(!forbidden.exists());
    assert_eq!(app.plugins.read().unwrap().len(), 1);
    let installed = cache
        .join(os)
        .join(arch)
        .join(format!("fixture-v1.0.0.{ext}"));
    assert!(installed.is_file());
    let native = app.plugins.read().unwrap()[0].native.clone();
    let mut ready = app.home.as_ref().unwrap().subscribe();
    while ready.borrow().is_none() {
        ready.changed().await.unwrap();
    }
    *tasks.lock().unwrap() = vec![json!({"id":7,"operation":"delete","plugin_id":"fixture"})];
    updates
        .send(serde_json::to_vec(&*config.lock().unwrap()).unwrap())
        .unwrap();
    let report = report_rx.recv().await.unwrap();
    assert_eq!(report["task_id"], 7);
    assert_eq!(report["phase"], "delete");
    assert_eq!(report["plugins"][0]["install_status"], "deleted");
    assert!(!installed.exists());
    assert!(native.is_closed());
    assert!(app.plugins.read().unwrap().is_empty());
    app.shutdown().await.unwrap();
    peer_stop.cancel();
    pump.abort();
    peer.await.unwrap();
    tls_task.abort();
}

#[tokio::test]
async fn home_delete_tasks_wait_for_each_status_ack_and_survive_reconnect() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    let replacement = directory.path().join("replacement");
    std::fs::create_dir(&plugins).unwrap();
    std::fs::create_dir(&replacement).unwrap();
    let (_, _, extension) = oxyproxy_api::runtime::plugin_store::current_platform();
    let first = plugins.join(format!("first-v1.0.0.{extension}"));
    let second = plugins.join(format!("second-v1.0.0.{extension}"));
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/compat/home_plugins/native.c")
        .arg("-o")
        .arg(&first)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::copy(&first, &second).unwrap();
    let replacement_first = replacement.join(first.file_name().unwrap());
    let replacement_second = replacement.join(second.file_name().unwrap());
    std::fs::copy(&first, &replacement_first).unwrap();
    std::fs::copy(&second, &replacement_second).unwrap();
    let remote = Arc::new(Mutex::new(json!({
        "credential-concurrency":{"cpa-heartbeat-timeout":"1h"},
        "plugins":{"enabled":true,"dir":plugins,"auth-revision":1,"configs":{
            "first":{"enabled":true,"store":{"version":"1.0.0"}},
            "second":{"enabled":true,"store":{"version":"1.0.0"}}
        }}
    })));
    let tasks = Arc::new(Mutex::new(Vec::<Value>::new()));
    let (reports, mut report_rx) = mpsc::unbounded_channel::<(Value, oneshot::Sender<bool>)>();
    let (subscriptions, mut subscription_rx) = mpsc::unbounded_channel();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut settings = HomeConfig::new(listener.local_addr().unwrap().to_string());
    settings.cluster_discovery = false;
    let stop = CancellationToken::new();
    let peer_stop = stop.clone();
    let snapshot = remote.clone();
    let queued = tasks.clone();
    let peer = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! {
                _ = peer_stop.cancelled() => break,
                socket = listener.accept() => socket.unwrap().0,
            };
            let stop = peer_stop.clone();
            let remote = snapshot.clone();
            let tasks = queued.clone();
            let reports = reports.clone();
            let subscriptions = subscriptions.clone();
            connections.spawn(async move {
                let mut connection = Connection::new(socket);
                loop {
                    let frame = tokio::select! {
                        _ = stop.cancelled() => return,
                        frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => return },
                    };
                    let Frame::Array(Some(args)) = frame else { panic!("expected Home command") };
                    let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                    match (args[0].as_ref(), args.get(1).map(Bytes::as_ref)) {
                        (b"PING", _) => connection.stream.write_all(b"+PONG\r\n").await.unwrap(),
                        (b"GET", Some(b"config")) => {
                            let bytes = serde_json::to_vec(&*remote.lock().unwrap()).unwrap();
                            bulk(&mut connection.stream, &bytes).await;
                        }
                        (b"GET", Some(b"plugin-sync")) => bulk(&mut connection.stream, br#"{"schema_version":1,"expires_at":"2099-01-01T00:00:00Z","items":[]}"#).await,
                        (b"GET", Some(b"plugin-tasks")) => {
                            let bytes = serde_json::to_vec(&*tasks.lock().unwrap()).unwrap();
                            bulk(&mut connection.stream, &bytes).await;
                        }
                        (b"RPUSH", Some(b"plugin-status")) => {
                            let report = serde_json::from_slice(&args[2]).unwrap();
                            let (ack, response) = oneshot::channel();
                            reports.send((report, ack)).unwrap();
                            let accepted = tokio::select! {
                                _ = stop.cancelled() => return,
                                response = response => match response { Ok(accepted) => accepted, Err(_) => return },
                            };
                            let reply = if accepted { &b":1\r\n"[..] } else { &b"-ERR rejected\r\n"[..] };
                            if connection.stream.write_all(reply).await.is_err() { return; }
                        }
                        (b"SUBSCRIBE", _) => {
                            connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap();
                            subscriptions.send(connection.stream).unwrap();
                            return;
                        }
                        _ => panic!("unexpected Home request {args:?}"),
                    }
                }
            });
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    });
    let node = Config::parse_yaml(br#"{"home":{"enabled":true,"node-id":"task-node"}}"#).unwrap();
    let opening = tokio::spawn(Application::open(
        node,
        BackendConfig::Home,
        ApplicationOptions {
            home: Some(settings),
            local_model: true,
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    ));
    let (initial, ack) = report_rx.recv().await.unwrap();
    assert_eq!(initial["task"], "plugin-sync");
    ack.send(true).unwrap();
    let app = opening.await.unwrap().unwrap();
    let subscription = subscription_rx.recv().await.unwrap();
    let mut ready = app.home.as_ref().unwrap().subscribe();
    while ready.borrow().is_none() {
        ready.changed().await.unwrap();
    }
    let natives = app.plugins.read().unwrap().clone();
    assert_eq!(natives.len(), 2);
    let first_native = natives
        .iter()
        .find(|plugin| plugin.native.id() == "first")
        .unwrap()
        .native
        .clone();
    let second_native = natives
        .iter()
        .find(|plugin| plugin.native.id() == "second")
        .unwrap()
        .native
        .clone();

    remote.lock().unwrap()["plugins"]["auth-revision"] = json!(2);
    *tasks.lock().unwrap() = vec![
        json!({"id":31,"operation":"delete","plugin_id":"first"}),
        json!({"id":32,"operation":"delete","plugin_id":"second"}),
    ];
    let applying = tokio::spawn({
        let app = app.clone();
        async move { app.reload().await }
    });
    let (sync, ack) = report_rx.recv().await.unwrap();
    assert_eq!(sync["task"], "plugin-sync");
    assert_eq!(sync["phase"], "load");
    assert!(first.exists() && second.exists());
    assert!(!first_native.is_closed() && !second_native.is_closed());
    ack.send(true).unwrap();
    let (deletion, held) = report_rx.recv().await.unwrap();
    assert_eq!(deletion["task_id"], 31);
    assert_eq!(deletion["plugins"][0]["install_status"], "deleted");
    assert!(!first.exists() && second.exists());
    assert!(first_native.is_closed() && !second_native.is_closed());
    std::fs::write(&first, b"must not be deleted again").unwrap();

    // Cancel while task one's ACK is held, then reconnect with a different root and no task redelivery.
    applying.abort();
    assert!(applying.await.unwrap_err().is_cancelled());
    drop(held);
    *remote.lock().unwrap() = json!({"plugins":{"enabled":false,"dir":replacement,"configs":{}}});
    tasks.lock().unwrap().clear();
    drop(subscription);
    let (retry, ack) = report_rx.recv().await.unwrap();
    assert_eq!(retry, deletion);
    assert_eq!(std::fs::read(&first).unwrap(), b"must not be deleted again");
    assert!(second.exists());
    ack.send(true).unwrap();
    let (deletion, ack) = report_rx.recv().await.unwrap();
    assert_eq!(deletion["task_id"], 32);
    assert_eq!(deletion["plugins"][0]["install_status"], "deleted");
    assert_eq!(deletion["plugins"][0]["path"], json!(second));
    assert!(!second.exists());
    assert!(second_native.is_closed());
    assert!(replacement_first.exists() && replacement_second.exists());
    ack.send(true).unwrap();
    let (sync, ack) = report_rx.recv().await.unwrap();
    assert_eq!(sync["task"], "plugin-sync");
    ack.send(true).unwrap();
    let _subscription = subscription_rx.recv().await.unwrap();
    while ready.borrow().is_none() {
        ready.changed().await.unwrap();
    }
    assert_eq!(std::fs::read(&first).unwrap(), b"must not be deleted again");
    assert!(replacement_first.exists() && replacement_second.exists());
    app.shutdown().await.unwrap();
    stop.cancel();
    peer.await.unwrap();
}

#[tokio::test]
async fn disabling_native_plugin_cancels_callbacks_before_waiting_for_active_calls() {
    callback_lifecycle("disable").await;
}

#[tokio::test]
async fn shutdown_cancels_callbacks_without_lifecycle_rpcs_or_timeouts() {
    callback_lifecycle("shutdown").await;
}

#[tokio::test]
async fn home_delete_closes_loaded_and_retired_instances_before_unlink() {
    callback_lifecycle("home-delete").await;
}

#[tokio::test]
async fn home_unlink_failure_leaves_enabled_plugin_detached_without_reregistering() {
    callback_lifecycle("home-unlink-failure").await;
}

async fn callback_lifecycle(mode: &str) {
    use oxyproxy_api::plugin::PluginError;
    use std::os::fd::AsRawFd;
    use tokio::net::UnixStream;

    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    let (_, _, extension) = oxyproxy_api::runtime::plugin_store::current_platform();
    let library = plugins.join(format!("disable-v1.0.0.{extension}"));
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC", "-pthread"][..]
        } else {
            &["-shared", "-fPIC", "-pthread"][..]
        })
        .arg("tests/fixtures/compat/home_plugins/disable_callback.c")
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let auth_dir = directory.path().join("auth");
    let config_path = directory.path().join("config.yaml");
    let bytes = serde_json::to_vec(&json!({
        "port":0, "auth-dir":auth_dir,
        "credential-concurrency":{"cpa-heartbeat-timeout":"1h"},
        "plugins":{"enabled":true,"dir":plugins,"configs":{"disable":{"enabled":true,"store":{"version":"1.0.0"}}}}
    }))
    .unwrap();
    std::fs::write(&config_path, &bytes).unwrap();
    let home_mode = mode.starts_with("home-");
    let remote = Arc::new(Mutex::new(serde_json::from_slice::<Value>(&bytes).unwrap()));
    let tasks = Arc::new(Mutex::new(Vec::<Value>::new()));
    let (reports, mut report_rx) = mpsc::unbounded_channel::<Value>();
    let peer_stop = CancellationToken::new();
    let (settings, peer) = if home_mode {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut settings = HomeConfig::new(listener.local_addr().unwrap().to_string());
        settings.cluster_discovery = false;
        let stop = peer_stop.clone();
        let remote = remote.clone();
        let tasks = tasks.clone();
        let peer = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! {
                    _ = stop.cancelled() => break,
                    socket = listener.accept() => socket.unwrap().0,
                };
                let remote = remote.clone();
                let tasks = tasks.clone();
                let reports = reports.clone();
                let stop = stop.clone();
                connections.spawn(async move {
                    let mut connection = Connection::new(socket);
                    loop {
                        let frame = tokio::select! {
                            _ = stop.cancelled() => return,
                            frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => return },
                        };
                        let Frame::Array(Some(args)) = frame else { panic!("expected Home command") };
                        let args: Vec<_> = args.into_iter().map(|v| v.bytes().unwrap().unwrap()).collect();
                        match (args[0].as_ref(), args.get(1).map(Bytes::as_ref)) {
                            (b"PING", _) => connection.stream.write_all(b"+PONG\r\n").await.unwrap(),
                            (b"GET", Some(b"config")) => {
                                let bytes = serde_json::to_vec(&*remote.lock().unwrap()).unwrap();
                                bulk(&mut connection.stream, &bytes).await;
                            }
                            (b"GET", Some(b"plugin-sync")) => bulk(&mut connection.stream, br#"{"schema_version":1,"expires_at":"2099-01-01T00:00:00Z","items":[]}"#).await,
                            (b"GET", Some(b"plugin-tasks")) => {
                                let bytes = serde_json::to_vec(&*tasks.lock().unwrap()).unwrap();
                                bulk(&mut connection.stream, &bytes).await;
                            }
                            (b"RPUSH", Some(b"plugin-status")) => {
                                let report: Value = serde_json::from_slice(&args[2]).unwrap();
                                if report["task"] == "plugin-delete" { tasks.lock().unwrap().clear(); }
                                reports.send(report).unwrap();
                                connection.stream.write_all(b":1\r\n").await.unwrap();
                            }
                            (b"SUBSCRIBE", _) => {
                                connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap();
                                stop.cancelled().await;
                                return;
                            }
                            _ => panic!("unexpected Home request {args:?}"),
                        }
                    }
                });
            }
            while let Some(result) = connections.join_next().await {
                result.unwrap();
            }
        });
        (Some(settings), Some(peer))
    } else {
        (None, None)
    };
    let node = if home_mode {
        Config::parse_yaml(br#"{"port":0,"home":{"enabled":true,"node-id":"callback-node"}}"#)
            .unwrap()
    } else {
        Config::parse_yaml(&bytes).unwrap()
    };
    let backend = if home_mode {
        BackendConfig::Home
    } else {
        BackendConfig::Local {
            auth_dir,
            config_path,
        }
    };
    let app = Application::open(
        node,
        backend,
        ApplicationOptions {
            home: settings,
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    if home_mode {
        assert_eq!(report_rx.recv().await.unwrap()["task"], "plugin-sync");
        let mut ready = app.home.as_ref().unwrap().subscribe();
        while ready.borrow().is_none() {
            ready.changed().await.unwrap();
        }
    }
    let adapter = app.plugins.read().unwrap()[0].clone();
    let native = adapter.native.clone();
    let mut replacement = None;
    if home_mode {
        // A selected replacement retires the old instance without closing its admitted call.
        let next = directory.path().join("replacement");
        std::fs::create_dir(&next).unwrap();
        let path = next.join(library.file_name().unwrap());
        std::fs::copy(&library, &path).unwrap();
        std::fs::copy(&library, next.join(format!("survivor-v1.0.0.{extension}"))).unwrap();
        remote.lock().unwrap()["plugins"]["configs"]["survivor"] =
            json!({"enabled":true,"store":{"version":"1.0.0"}});
        remote.lock().unwrap()["plugins"]["dir"] = json!(next);
        app.reload().await.unwrap();
        assert_eq!(app.plugins.read().unwrap().len(), 2);
        assert_eq!(report_rx.recv().await.unwrap()["task"], "plugin-sync");
        replacement = Some(
            app.plugins
                .read()
                .unwrap()
                .iter()
                .find(|plugin| plugin.native.id() == "disable")
                .unwrap()
                .native
                .clone(),
        );
        assert_ne!(
            native.instance_id(),
            replacement.as_ref().unwrap().instance_id()
        );
        assert!(!native.is_closed());
    }
    let (gate, native_gate) = std::os::unix::net::UnixStream::pair().unwrap();
    native
        .call(
            CancellationToken::new(),
            "fixture.gate",
            &native_gate.as_raw_fd().to_ne_bytes(),
        )
        .await
        .unwrap();
    drop(native_gate);
    gate.set_nonblocking(true).unwrap();
    let mut gate = UnixStream::from_std(gate).unwrap();
    let probe = native
        .call(CancellationToken::new(), "fixture.state", b"{}")
        .await
        .unwrap();
    let state = unsafe {
        std::mem::transmute::<usize, unsafe extern "C" fn(*mut u32)>(usize::from_ne_bytes(
            probe.try_into().unwrap(),
        ))
    };
    let mut baseline = [0; 5];
    unsafe { state(baseline.as_mut_ptr()) };
    let prior_lifecycle_calls = baseline[3];

    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/held", upstream.local_addr().unwrap());
    let scope = native.open_callback(CancellationToken::new()).unwrap();
    let cancellation = scope.cancellation();
    let quota = tokio::spawn({
        let native = native.clone();
        async move {
            native
                .rpc_with_scope::<Value>(&scope, "quota.fetch", &json!({"url":url}))
                .await
        }
    });
    let (mut socket, _) = upstream.accept().await.unwrap();
    let mut request = BytesMut::new();
    while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
        assert_ne!(socket.read_buf(&mut request).await.unwrap(), 0);
    }
    let mut counts = [0; 5];
    unsafe { state(counts.as_mut_ptr()) };
    assert_eq!(counts, [1, 0, 0, prior_lifecycle_calls, 0]);

    let unlink_failure = mode == "home-unlink-failure";
    let target_dir = remote.lock().unwrap()["plugins"]["dir"]
        .as_str()
        .unwrap()
        .to_owned();
    if unlink_failure {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&target_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    }
    if home_mode {
        *tasks.lock().unwrap() = vec![json!({"id":17,"operation":"delete","plugin_id":"disable"})];
    }
    let operation = tokio::spawn({
        let app = app.clone();
        let mode = mode.to_owned();
        async move {
            match mode.as_str() {
                "disable" => {
                    app.management_save_plugin_config(
                        "disable",
                        Some(&json!({"enabled":false})),
                        true,
                    )
                    .await
                }
                "shutdown" => app.shutdown().await,
                _ => app.reload().await,
            }
        }
    });
    let event = gate.read_u8().await.unwrap();
    if event == b'Q' {
        // Unblock the broken ordering before failing so the native worker cannot hang the test runner.
        native.shutdown();
        assert_eq!(gate.read_u8().await.unwrap(), b'C');
        gate.write_all(b"R").await.unwrap();
        quota.await.unwrap().unwrap();
        operation.await.unwrap().unwrap();
        app.shutdown().await.unwrap();
        panic!("{mode} called a callback-dependent lifecycle RPC before canceling callbacks");
    }
    assert_eq!(event, b'C');
    operation.await.unwrap().unwrap();
    if home_mode {
        let report = report_rx.recv().await.unwrap();
        assert_eq!(report["task_id"], 17);
        assert_eq!(report["ok"], !unlink_failure);
        assert_eq!(
            report["plugins"][0]["install_status"],
            if unlink_failure { "failed" } else { "deleted" }
        );
        assert!(replacement.as_ref().unwrap().is_closed());
        // Deletion changes runtime state, not the authoritative enabled flag.
        assert_eq!(
            app.config.read().unwrap().value["plugins"]["configs"]["disable"]["enabled"],
            true
        );
        assert_eq!(
            std::path::Path::new(&target_dir)
                .join(library.file_name().unwrap())
                .exists(),
            unlink_failure
        );
        let survivors = app.plugins.read().unwrap().clone();
        assert_eq!(survivors.len(), 1);
        assert_eq!(survivors[0].native.id(), "survivor");
        assert!(!survivors[0].native.is_closed());
        assert_eq!(app.management_plugins().await.len(), 1);
        assert!(!app.management_plugin_busy("disable").await);
        if unlink_failure {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&target_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    assert!(native.is_closed());
    assert!(cancellation.is_cancelled());
    assert!(!quota.is_finished(), "the admitted ABI call is still held");
    if home_mode {
        assert_eq!(app.plugins.read().unwrap().len(), 1);
        assert_eq!(app.management_plugins().await.len(), 1);
    } else {
        assert!(app.plugins.read().unwrap().is_empty());
        assert!(app.management_plugins().await.is_empty());
    }
    assert!(!app.management_plugin_busy("disable").await);
    assert!(matches!(
        native.open_callback(CancellationToken::new()),
        Err(PluginError::Closed)
    ));
    assert!(matches!(
        adapter
            .invoke(CancellationToken::new(), "quota.fetch", json!({}))
            .await,
        Err(PluginError::Closed)
    ));
    app.shutdown().await.unwrap();
    native.shutdown();
    unsafe { state(counts.as_mut_ptr()) };
    assert_eq!(counts, [1, 1, 0, prior_lifecycle_calls, 0]);

    gate.write_all(b"R").await.unwrap();
    assert_eq!(
        quota.await.unwrap().unwrap(),
        json!({"canceled":true,"late_callback_rejected":true})
    );
    assert_eq!(gate.read_u8().await.unwrap(), b'S');
    app.shutdown().await.unwrap();
    native.shutdown();
    unsafe { state(counts.as_mut_ptr()) };
    assert_eq!(counts, [1, 1, 1, prior_lifecycle_calls, 1]);
    peer_stop.cancel();
    if let Some(peer) = peer {
        peer.await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn applying_lifetime_is_bound_before_ack_and_never_published_while_staging() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let stop = CancellationToken::new();
    let peer_stop = stop.clone();
    let (acks, mut ack_rx) = mpsc::unbounded_channel();
    let generation = Arc::new(AtomicUsize::new(0));
    let state = generation.clone();
    let peer = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! {_=peer_stop.cancelled()=>break,socket=listener.accept()=>socket.unwrap().0};
            let acks = acks.clone();
            let generation = state.clone();
            let stop = peer_stop.clone();
            connections.spawn(async move{let mut connection=Connection::new(socket);loop{let frame=tokio::select!{_=stop.cancelled()=>return,frame=connection.receive()=>match frame{Ok(frame)=>frame,Err(_)=>return}};let Frame::Array(Some(args))=frame else{panic!()};let args:Vec<_>=args.into_iter().map(|v|v.bytes().unwrap().unwrap()).collect();match args[0].as_ref(){b"PING"=>connection.stream.write_all(b"+PONG\r\n").await.unwrap(),b"SUBSCRIBE"=>{acks.send(generation.fetch_add(1,Ordering::SeqCst)).unwrap();connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap();if generation.load(Ordering::SeqCst)==1{return;}},b"GET"=>{let value=if args[1]=="config"{b"port: 8317\n".to_vec()}else{format!("lifetime-{}",generation.load(Ordering::SeqCst)).into_bytes()};bulk(&mut connection.stream,&value).await;},_=>panic!("unexpected {args:?}")}}});
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    });
    let mut settings = HomeConfig::new(authority);
    settings.cluster_discovery = false;
    let initial = HomeClient::new(
        settings,
        Arc::new(Transport::new(Default::default()).unwrap()),
    );
    let runtime = Arc::new(HomeRuntime::new(initial));
    let callback_runtime = runtime.clone();
    let (applied, mut apply_rx) = mpsc::unbounded_channel();
    let (release, permit) = oneshot::channel();
    let permit = Arc::new(tokio::sync::Mutex::new(Some(permit)));
    let cancellation = CancellationToken::new();
    let task_cancel = cancellation.clone();
    let runner = runtime.clone();
    let task = tokio::spawn(async move {
        runner
            .run(
                task_cancel,
                move |client, _| {
                    let runtime = callback_runtime.clone();
                    let applied = applied.clone();
                    let permit = permit.clone();
                    async move {
                        assert!(runtime.current().is_none());
                        let value = client
                            .kv_get("lifetime", &CancellationToken::new())
                            .await?
                            .unwrap();
                        applied.send((client, value)).unwrap();
                        if let Some(permit) = permit.lock().await.take() {
                            permit.await.unwrap();
                        }
                        Ok(())
                    }
                },
                |_, _| async { Ok(()) },
            )
            .await
    });
    let (first, value) = apply_rx.recv().await.unwrap();
    assert_eq!(value, "lifetime-0");
    assert!(ack_rx.try_recv().is_err());
    release.send(()).unwrap();
    assert_eq!(ack_rx.recv().await.unwrap(), 0);
    let (second, value) = apply_rx.recv().await.unwrap();
    assert_eq!(value, "lifetime-1");
    assert!(!Arc::ptr_eq(&first, &second));
    assert!(!first.heartbeat_ok());
    assert_eq!(ack_rx.recv().await.unwrap(), 1);
    let mut ready = runtime.subscribe();
    while ready.borrow().is_none() {
        ready.changed().await.unwrap();
    }
    assert!(Arc::ptr_eq(ready.borrow().as_ref().unwrap(), &second));
    cancellation.cancel();
    task.await.unwrap().unwrap();
    assert!(runtime.current().is_none());
    stop.cancel();
    peer.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnect_cancels_staged_update_before_new_lifetime_is_published() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let stop = CancellationToken::new();
    let peer_stop = stop.clone();
    let disconnect = CancellationToken::new();
    let peer_disconnect = disconnect.clone();
    let subscriptions = Arc::new(AtomicUsize::new(0));
    let count = subscriptions.clone();
    let peer = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! {_=peer_stop.cancelled()=>break,socket=listener.accept()=>socket.unwrap().0};
            let stop = peer_stop.clone();
            let disconnect = peer_disconnect.clone();
            let count = count.clone();
            connections.spawn(async move {let mut connection=Connection::new(socket);loop {
            let frame=tokio::select!{_=stop.cancelled()=>return,frame=connection.receive()=>match frame{Ok(frame)=>frame,Err(_)=>return}};
            let Frame::Array(Some(args))=frame else{panic!()};let args:Vec<_>=args.into_iter().map(|arg|arg.bytes().unwrap().unwrap()).collect();
            match args[0].as_ref() {
                b"GET"=>bulk(&mut connection.stream,b"port: 8317\n").await,
                b"PING"=>connection.stream.write_all(b"+PONG\r\n").await.unwrap(),
                b"SUBSCRIBE"=>{
                    let first=count.fetch_add(1,Ordering::SeqCst)==0;
                    connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap();
                    if first {connection.stream.write_all(b"*3\r\n$7\r\nmessage\r\n$6\r\nconfig\r\n$11\r\nport: 8317\n\r\n").await.unwrap();tokio::select!{_=stop.cancelled()=>{},_=disconnect.cancelled()=>{}};return;}
                },_=>panic!("unexpected {args:?}"),
            }
        }});
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    });
    let mut settings = HomeConfig::new(authority);
    settings.cluster_discovery = false;
    let runtime = Arc::new(HomeRuntime::new(HomeClient::new(
        settings,
        Arc::new(Transport::new(Default::default()).unwrap()),
    )));
    let (applied, mut observed) = mpsc::unbounded_channel();
    let callbacks = Arc::new(AtomicUsize::new(0));
    let cancel = CancellationToken::new();
    let runner = runtime.clone();
    let stopping = cancel.clone();
    let task = tokio::spawn(async move {
        let callback_runtime = runner.clone();
        runner
            .run(
                stopping,
                move |client, _| {
                    let index = callbacks.fetch_add(1, Ordering::SeqCst);
                    let runtime = callback_runtime.clone();
                    let applied = applied.clone();
                    async move {
                        assert!(runtime.current().is_none());
                        applied.send((index, client)).unwrap();
                        if index == 1 {
                            std::future::pending::<()>().await;
                        }
                        Ok(())
                    }
                },
                |_, _| async { Ok(()) },
            )
            .await
    });
    let (_, first) = observed.recv().await.unwrap();
    assert_eq!(observed.recv().await.unwrap().0, 1);
    assert!(runtime.current().is_none());
    disconnect.cancel();
    let (index, next) = observed.recv().await.unwrap();
    assert_eq!(index, 2);
    assert!(!Arc::ptr_eq(&first, &next));
    assert!(!first.heartbeat_ok());
    let mut ready = runtime.subscribe();
    while ready.borrow().is_none() {
        ready.changed().await.unwrap();
    }
    assert!(Arc::ptr_eq(ready.borrow().as_ref().unwrap(), &next));
    cancel.cancel();
    task.await.unwrap().unwrap();
    stop.cancel();
    peer.await.unwrap();
}
