use axum::{
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode},
    response::Response,
};
use bytes::Bytes;
use oxyproxy_api::{
    home::{
        DispatchRequest, HomeClient, HomeConfig, HomeError,
        release::ReleaseFrame,
        resp::{Connection, Frame},
    },
    runtime::backends::{
        git::{GitConfig, GitStore},
        s3::{S3Config, S3Store},
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

fn transport() -> Arc<oxyproxy_api::transport::Transport> {
    Arc::new(oxyproxy_api::transport::Transport::new(Default::default()).unwrap())
}
fn bulk(bytes: &[u8]) -> Vec<u8> {
    let mut wire = format!("${}\r\n", bytes.len()).into_bytes();
    wire.extend_from_slice(bytes);
    wire.extend_from_slice(b"\r\n");
    wire
}
fn args(frame: Frame) -> Vec<Bytes> {
    let Frame::Array(Some(values)) = frame else {
        panic!("expected Redis command")
    };
    values
        .into_iter()
        .map(|value| value.bytes().unwrap().unwrap())
        .collect()
}

#[tokio::test]
async fn home_subscription_dispatch_and_cumulative_release_wire() {
    tokio::time::timeout(std::time::Duration::from_secs(5),async{
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let authority=listener.local_addr().unwrap().to_string();let stop=CancellationToken::new();let stopped=stop.clone();let commands=Arc::new(Mutex::new(Vec::<Vec<Bytes>>::new()));let recorded=commands.clone();
        let peer=tokio::spawn(async move{let mut clients=tokio::task::JoinSet::new();loop{tokio::select!{_=stopped.cancelled()=>break,result=listener.accept()=>{let(stream,_)=result.unwrap();let recorded=recorded.clone();let stopped=stopped.clone();clients.spawn(async move{let mut connection=Connection::new(stream);loop{let received=tokio::select!{_=stopped.cancelled()=>break,result=connection.receive()=>result};let Ok(frame)=received else{break};let args=args(frame);recorded.lock().unwrap().push(args.clone());let response=match args[0].as_ref(){b"GET" if args[1].as_ref()==b"config"=>bulk(b"port: 8317\nhome-scheduler-protocol: 2\n"),b"PING"=>b"+PONG\r\n".to_vec(),b"SUBSCRIBE"=>b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n".to_vec(),b"RPOP"=>bulk(br#"{"credential_id":"codex.json","model":"m"}"#),b"LPUSH"=>b":1\r\n".to_vec(),_=>panic!("unexpected Home command: {args:?}")};connection.stream.write_all(&response).await.unwrap();}});}}}clients.abort_all();while clients.join_next().await.is_some(){}});
        let mut config=HomeConfig::new(authority);config.lifecycle_revision=1;config.cluster_discovery=false;let client=HomeClient::new(config,transport());let subscription=client.clone();let cancel=CancellationToken::new();let cancelled=cancel.clone();let(ready,wait_ready)=tokio::sync::oneshot::channel();
        let task=tokio::spawn(async move{subscription.run_subscription(cancelled,|bytes|async move{assert!(bytes.starts_with(b"port:"));Ok(())},move||{let _=ready.send(());}).await});wait_ready.await.unwrap();assert!(client.heartbeat_ok());
        let request=DispatchRequest::new("m".into());let reply=client.dispatch(&request,&CancellationToken::new()).await.unwrap();assert_eq!(serde_json::from_slice::<Value>(&reply).unwrap()["credential_id"],"codex.json");
        client.push_release(&ReleaseFrame{credential_id:"codex.json".into(),model:"m".into(),release_seq:3},&CancellationToken::new()).await.unwrap();cancel.cancel();task.await.unwrap().unwrap();assert!(!client.heartbeat_ok());assert!(matches!(client.dispatch(&request,&CancellationToken::new()).await,Err(HomeError::Fenced)));
        let commands=commands.lock().unwrap();let subscribe=commands.iter().find(|args|args[0].as_ref()==b"SUBSCRIBE").unwrap();assert_eq!(subscribe[2].as_ref(),b"1");assert_eq!(subscribe[3].as_ref(),client.instance_id.as_bytes());
        let dispatch=commands.iter().find(|args|args[0].as_ref()==b"RPOP").unwrap();assert_eq!(dispatch[1].as_ref(),serde_json::to_vec(&request).unwrap());let release=commands.iter().find(|args|args[0].as_ref()==b"LPUSH").unwrap();assert_eq!(release[1].as_ref(),b"concurrency-release");assert_eq!(release[2].as_ref(),br#"{"credential_id":"codex.json","model":"m","release_seq":3}"#);drop(commands);
        stop.cancel();peer.await.unwrap();client.close();
    }).await.unwrap();
}

#[tokio::test]
async fn home_ambiguous_dispatch_fences_no_retry() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = HomeClient::new(
        HomeConfig::new(listener.local_addr().unwrap().to_string()),
        transport(),
    );
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut connection = Connection::new(stream);
        assert_eq!(
            args(connection.receive().await.unwrap())[0].as_ref(),
            b"PING"
        );
        connection.stream.write_all(b"+PONG\r\n").await.unwrap();
        assert_eq!(
            args(connection.receive().await.unwrap())[0].as_ref(),
            b"RPOP"
        );
    });
    let request = DispatchRequest::new("m".into());
    assert!(matches!(
        client.dispatch(&request, &CancellationToken::new()).await,
        Err(HomeError::AmbiguousDispatch)
    ));
    assert!(matches!(
        client.dispatch(&request, &CancellationToken::new()).await,
        Err(HomeError::Fenced)
    ));
    peer.await.unwrap();
}

#[derive(Default)]
struct ObjectPeer {
    objects: BTreeMap<String, (String, Bytes)>,
    next: u64,
    requests: Vec<(Method, String, HeaderMap)>,
}
async fn object_request(State(state): State<Arc<Mutex<ObjectPeer>>>, request: Request) -> Response {
    let (method, uri, headers) = (
        request.method().clone(),
        request.uri().clone(),
        request.headers().clone(),
    );
    let body = to_bytes(request.into_body(), 1024 * 1024).await.unwrap();
    let query: BTreeMap<_, _> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    assert_eq!(
        query.get("X-Amz-Algorithm").map(String::as_str),
        Some("AWS4-HMAC-SHA256")
    );
    assert!(query["X-Amz-Credential"].starts_with("fixture/"));
    assert_eq!(query["X-Amz-Signature"].len(), 64);
    let mut state = state.lock().unwrap();
    let path = uri.path().to_owned();
    state
        .requests
        .push((method.clone(), path.clone(), headers.clone()));
    let mut response = Response::new(Body::empty());
    if path == "/bucket/" || path == "/bucket" {
        if method == Method::GET {
            let prefix = query.get("prefix").unwrap();
            let items=state.objects.iter().filter(|(key,_)|key.strip_prefix("/bucket/").is_some_and(|key|key.starts_with(prefix))).map(|(key,_)|format!("<Contents><Key>{}</Key><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>fixture</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>",key.trim_start_matches("/bucket/"))).collect::<String>();
            *response.body_mut() = Body::from(format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>bucket</Name><Prefix>{prefix}</Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{items}</ListBucketResult>"
            ));
        }
        return response;
    }
    match method {
        Method::GET | Method::HEAD => {
            if let Some((etag, bytes)) = state.objects.get(&path) {
                response
                    .headers_mut()
                    .insert(http::header::ETAG, HeaderValue::from_str(etag).unwrap());
                if method == Method::GET {
                    *response.body_mut() = Body::from(bytes.clone());
                }
            } else {
                *response.status_mut() = StatusCode::NOT_FOUND;
            }
        }
        Method::PUT => {
            let exists = state.objects.get(&path);
            if headers
                .get(http::header::IF_NONE_MATCH)
                .is_some_and(|value| value == "*")
                && exists.is_some()
                || headers.get(http::header::IF_MATCH).is_some_and(|value| {
                    exists.is_none_or(|(etag, _)| value.as_bytes() != etag.as_bytes())
                })
            {
                *response.status_mut() = StatusCode::PRECONDITION_FAILED;
            } else {
                state.next += 1;
                let etag = format!("\"{}\"", state.next);
                state.objects.insert(path, (etag.clone(), body));
                response
                    .headers_mut()
                    .insert(http::header::ETAG, HeaderValue::from_str(&etag).unwrap());
            }
        }
        Method::DELETE => {
            state.objects.remove(&path);
            *response.status_mut() = StatusCode::NO_CONTENT;
        }
        _ => panic!("unexpected S3 operation"),
    }
    response
}
#[tokio::test]
async fn s3_real_http_conditionals_mirror_and_refresh_journal() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::new(Mutex::new(ObjectPeer::default()));
    let peer = state.clone();
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new()
                .fallback(object_request)
                .with_state(peer),
        )
        .with_graceful_shutdown(stopped.cancelled_owned())
        .await
        .unwrap();
    });
    let root = tempfile::tempdir().unwrap();
    let store = S3Store::new(
        S3Config {
            endpoint,
            bucket: "bucket".into(),
            access_key: "fixture".into(),
            secret_key: "fixture-secret".into(),
            region: "us-east-1".into(),
            prefix: "tenant".into(),
            path_style: true,
            local_path: root.path().into(),
        },
        transport(),
    )
    .unwrap();
    store.bootstrap(Some(b"port: 8317\n")).await.unwrap();
    store
        .save_auth(
            "codex.json",
            &json!({"type":"codex","unknown":{"keep":true}}),
        )
        .await
        .unwrap();
    store.save_config(b"port: 8318\n").await.unwrap();
    state.lock().unwrap().objects.insert(
        "/bucket/tenant/config/config.yaml".into(),
        ("\"concurrent\"".into(), Bytes::from_static(b"port: 8319\n")),
    );
    assert!(store.save_config(b"port: 8320\n").await.is_err());
    assert_eq!(
        std::fs::read(&store.mirror.config_path).unwrap(),
        b"port: 8318\n"
    );
    let key = "a".repeat(64);
    assert!(store.refresh_claim(&key).await.unwrap());
    assert!(!store.refresh_claim(&key).await.unwrap());
    assert_eq!(
        store.refresh_read(&key).await.unwrap().unwrap(),
        br#"{"stage":"pending"}"#
    );
    store.refresh_mark_dispatched(&key).await.unwrap();
    assert_eq!(
        store.refresh_read(&key).await.unwrap().unwrap(),
        br#"{"stage":"dispatched"}"#
    );
    store
        .refresh_complete(&key, br#"{"value":{"stage":"complete"}}"#)
        .await
        .unwrap();
    assert_eq!(
        store.refresh_read(&key).await.unwrap().unwrap(),
        br#"{"value":{"stage":"complete"}}"#
    );
    store.bootstrap(None).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(
            &std::fs::read(store.mirror.auth_dir.join("codex.json")).unwrap()
        )
        .unwrap()["unknown"]["keep"],
        true
    );
    store.delete_auth("codex.json").await.unwrap();
    assert!(!store.mirror.auth_dir.join("codex.json").exists());
    stop.cancel();
    server.await.unwrap();
}

#[test]
fn git_conflict_preserves_local_file_and_unrelated_staged_index() {
    let root = tempfile::tempdir().unwrap();
    let remote = root.path().join("remote.git");
    git2::Repository::init_bare(&remote).unwrap();
    let config = |path| GitConfig {
        url: remote.to_string_lossy().into(),
        username: String::new(),
        token: String::new(),
        branch: "main".into(),
        local_path: path,
    };
    let local = root.path().join("one");
    let one = GitStore::open(config(local.clone())).unwrap();
    one.save_auth(
        "first.json",
        &json!({"type":"codex","access_token":"first"}),
    )
    .unwrap();
    let two = GitStore::open(config(root.path().join("two"))).unwrap();
    std::fs::write(local.join("staged.txt"), b"staged user file").unwrap();
    let repo = git2::Repository::open(&local).unwrap();
    let mut index = repo.index().unwrap();
    index.add_path(Path::new("staged.txt")).unwrap();
    index.write().unwrap();
    let staged = index.get_path(Path::new("staged.txt"), 0).unwrap().id;
    one.save_auth("second.json", &json!({"type":"codex"}))
        .unwrap();
    assert_eq!(
        repo.index()
            .unwrap()
            .get_path(Path::new("staged.txt"), 0)
            .unwrap()
            .id,
        staged
    );
    assert!(
        two.save_auth("stale.json", &json!({"type":"codex"}))
            .is_err()
    );
    assert!(!two.mirror.auth_dir.join("stale.json").exists());
    two.sync().unwrap();
    two.save_auth("fresh.json", &json!({"type":"codex"}))
        .unwrap();
    one.sync().unwrap();
    std::fs::write(
        one.mirror.auth_dir.join("first.json"),
        b"local modification",
    )
    .unwrap();
    assert!(
        one.save_auth(
            "first.json",
            &json!({"type":"codex","access_token":"overwrite"})
        )
        .is_err()
    );
    assert_eq!(
        std::fs::read(one.mirror.auth_dir.join("first.json")).unwrap(),
        b"local modification"
    );
}
use std::path::Path;
