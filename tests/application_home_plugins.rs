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
        asn1::Asn1Time,
        bn::BigNum,
        hash::MessageDigest,
        pkey::PKey,
        rsa::Rsa,
        ssl::{Ssl, SslAcceptor, SslMethod},
        x509::{
            X509, X509NameBuilder,
            extension::{BasicConstraints, SubjectAlternativeName},
        },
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
    let ca = directory.path().join("ca.pem");
    std::fs::write(&ca, cert.to_pem().unwrap()).unwrap();
    let previous = std::env::var_os("SSL_CERT_FILE");
    unsafe {
        std::env::set_var("SSL_CERT_FILE", &ca);
    }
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
    config.lock().unwrap()["plugins"]["configs"]["fixture"]["enabled"] = json!(false);
    updates
        .send(serde_json::to_vec(&*config.lock().unwrap()).unwrap())
        .unwrap();
    let sync = report_rx.recv().await.unwrap();
    assert_eq!(sync["task"], "plugin-sync");
    assert_eq!(sync["ok"], true);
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
    unsafe {
        match previous {
            Some(value) => std::env::set_var("SSL_CERT_FILE", value),
            None => std::env::remove_var("SSL_CERT_FILE"),
        }
    };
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
    let runtime = Arc::new(HomeRuntime::new(initial, Duration::from_secs(2)));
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
    let runtime = Arc::new(HomeRuntime::new(
        HomeClient::new(
            settings,
            Arc::new(Transport::new(Default::default()).unwrap()),
        ),
        Duration::from_secs(2),
    ));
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
