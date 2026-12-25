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
use sha2::{Digest, Sha256};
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
async fn home_fractional_expiry_and_nullable_plugin_tasks_match_wire_contract() {
    use std::time::Duration;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = HomeClient::new(
        HomeConfig::new(listener.local_addr().unwrap().to_string()),
        transport(),
    );
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut connection = Connection::new(stream);
        for seconds in ["0", "1", "1", "2"] {
            assert_eq!(
                args(connection.receive().await.unwrap()),
                vec![
                    Bytes::from_static(b"EXPIRE"),
                    Bytes::from_static(b"cache"),
                    Bytes::copy_from_slice(seconds.as_bytes())
                ]
            );
            connection.stream.write_all(b":1\r\n").await.unwrap();
        }
        assert_eq!(
            args(connection.receive().await.unwrap()),
            vec![
                Bytes::from_static(b"GET"),
                Bytes::from_static(b"plugin-tasks")
            ]
        );
        connection.stream.write_all(&bulk(b"null")).await.unwrap();
    });
    let cancel = CancellationToken::new();
    for ttl in [
        Duration::ZERO,
        Duration::from_millis(500),
        Duration::from_millis(1500),
        Duration::from_millis(2500),
    ] {
        assert!(client.kv_expire("cache", ttl, &cancel).await.unwrap());
    }
    assert!(client.plugin_tasks(&cancel).await.unwrap().is_empty());
    peer.await.unwrap();
    client.close();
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
    omit_put_etag: bool,
    put_etag: Option<HeaderValue>,
    changed: Arc<tokio::sync::Notify>,
    pause_config_put: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
}
fn sigv4_encode(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 15)]));
        }
    }
    encoded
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
    let date = &query["X-Amz-Date"];
    let (access_key, scope) = query["X-Amz-Credential"].split_once('/').unwrap();
    assert_eq!(access_key, "fixture");
    assert_eq!(scope, format!("{}/us-east-1/s3/aws4_request", &date[..8]));
    let signed_headers = &query["X-Amz-SignedHeaders"];
    let names: Vec<_> = signed_headers.split(';').collect();
    assert!(names.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(names.contains(&"host"));
    for name in headers
        .keys()
        .filter(|name| matches!(name.as_str(), "if-match" | "if-none-match"))
    {
        assert!(names.contains(&name.as_str()));
    }
    let mut canonical_headers = String::new();
    for name in names {
        assert_eq!(name, name.to_ascii_lowercase());
        assert!(headers.contains_key(name));
        let values: Vec<_> = headers
            .get_all(name)
            .iter()
            .map(|value| {
                value
                    .to_str()
                    .unwrap()
                    .split_ascii_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect();
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(&values.join(","));
        canonical_headers.push('\n');
    }
    let mut canonical_query: Vec<_> = query
        .iter()
        .filter(|(name, _)| name.as_str() != "X-Amz-Signature")
        .map(|(name, value)| (sigv4_encode(name), sigv4_encode(value)))
        .collect();
    canonical_query.sort_unstable();
    let canonical_query = canonical_query
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&");
    let canonical_request = format!(
        "{method}\n{}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\nUNSIGNED-PAYLOAD",
        uri.path(),
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{:x}",
        Sha256::digest(canonical_request.as_bytes()),
    );
    let date_key = btls::hash::hmac_sha256(b"AWS4fixture-secret", date[..8].as_bytes()).unwrap();
    let region_key = btls::hash::hmac_sha256(&date_key, b"us-east-1").unwrap();
    let service_key = btls::hash::hmac_sha256(&region_key, b"s3").unwrap();
    let signing_key = btls::hash::hmac_sha256(&service_key, b"aws4_request").unwrap();
    let expected = btls::hash::hmac_sha256(&signing_key, string_to_sign.as_bytes()).unwrap();
    let signature = &query["X-Amz-Signature"];
    let received: [u8; 32] = std::array::from_fn(|index| {
        u8::from_str_radix(&signature[index * 2..index * 2 + 2], 16).unwrap()
    });
    assert_eq!(received, expected, "S3 signature for {method} {uri}");
    let (response, pause) = {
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
                    if !state.omit_put_etag {
                        response.headers_mut().insert(
                            http::header::ETAG,
                            state
                                .put_etag
                                .clone()
                                .unwrap_or_else(|| HeaderValue::from_str(&etag).unwrap()),
                        );
                    }
                }
            }
            Method::DELETE => {
                state.objects.remove(&path);
                *response.status_mut() = StatusCode::NO_CONTENT;
            }
            _ => panic!("unexpected S3 operation"),
        }
        let pause = if method == Method::PUT
            && uri.path().ends_with("config.yaml")
            && response.status().is_success()
        {
            state.pause_config_put.take()
        } else {
            None
        };
        state.changed.notify_one();
        (response, pause)
    };
    if let Some((published, resume)) = pause {
        published.notify_one();
        resume.notified().await;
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
    assert!(store.bootstrap(Some(b"port: [\n")).await.is_err());
    assert!(
        !state
            .lock()
            .unwrap()
            .objects
            .contains_key("/bucket/tenant/config/config.yaml")
    );
    store.bootstrap(Some(b"port: 8317\n")).await.unwrap();
    store
        .save_auth(
            "codex.json",
            &json!({"type":"codex","unknown":{"keep":true}}),
        )
        .await
        .unwrap();
    store.save_config(b"port: 8318\n").await.unwrap();
    assert!(store.save_auth("invalid.json", &json!([])).await.is_err());
    assert!(store.save_config(b"port: [\n").await.is_err());
    let last_published = std::fs::read(&store.mirror.config_path).unwrap();
    state.lock().unwrap().omit_put_etag = true;
    let error = store.save_config(b"port: 8320\n").await.unwrap_err();
    assert!(error.to_string().contains("version is unknown"));
    assert_eq!(
        std::fs::read(&store.mirror.config_path).unwrap(),
        last_published
    );
    assert!(store.save_config(b"port: 8321\n").await.is_err());
    state.lock().unwrap().omit_put_etag = false;
    store.bootstrap(None).await.unwrap();
    let last_published = std::fs::read(&store.mirror.config_path).unwrap();
    state.lock().unwrap().objects.insert(
        "/bucket/tenant/config/config.yaml".into(),
        ("\"concurrent\"".into(), Bytes::from_static(b"port: 8319\n")),
    );
    assert!(store.save_config(b"port: 8320\n").await.is_err());
    assert_eq!(
        std::fs::read(&store.mirror.config_path).unwrap(),
        last_published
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
    two.save_auth("stale.json", &json!({"type":"codex"}))
        .unwrap();
    assert!(two.mirror.auth_dir.join("stale.json").exists());
    assert!(two.mirror.auth_dir.join("second.json").exists());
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

#[test]
fn git_tracks_remote_default_and_preserves_local_ahead_commits() {
    let root = tempfile::tempdir().unwrap();
    let remote = root.path().join("remote.git");
    let bare = git2::Repository::init_bare(&remote).unwrap();
    let config = |name: &str, branch: &str| GitConfig {
        url: remote.to_string_lossy().into_owned(),
        username: String::new(),
        token: String::new(),
        branch: branch.into(),
        local_path: root.path().join(name),
    };
    let seed = GitStore::open(config("seed", "main")).unwrap();
    seed.save_config(b"port: 8317\n").unwrap();
    bare.set_head("refs/heads/main").unwrap();
    let follower = GitStore::open(config("follower", "")).unwrap();
    let repo = git2::Repository::open(&follower.mirror.root).unwrap();
    assert_eq!(repo.head().unwrap().name().unwrap(), "refs/heads/main");
    let base = repo.head().unwrap().target().unwrap();
    bare.reference(
        "refs/heads/other",
        base,
        false,
        "test default branch change",
    )
    .unwrap();
    bare.set_head("refs/heads/other").unwrap();
    follower.sync().unwrap();
    assert_eq!(repo.head().unwrap().name().unwrap(), "refs/heads/other");
    std::fs::write(follower.mirror.root.join("user.txt"), b"user commit").unwrap();
    let mut index = repo.index().unwrap();
    index.add_path(Path::new("user.txt")).unwrap();
    index.write().unwrap();
    let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
    let signature = git2::Signature::now("User", "user@example.test").unwrap();
    let parent = repo.find_commit(base).unwrap();
    let ahead = repo
        .commit(
            Some("HEAD"),
            &signature,
            &signature,
            "user commit",
            &tree,
            &[&parent],
        )
        .unwrap();
    follower.sync().unwrap();
    assert_eq!(repo.head().unwrap().target(), Some(ahead));
    assert_eq!(
        std::fs::read(follower.mirror.root.join("user.txt")).unwrap(),
        b"user commit"
    );
    assert!(
        follower
            .save_auth("cannot-upload-user-commit.json", &json!({"type":"codex"}))
            .is_err()
    );
    assert!(
        !follower
            .mirror
            .auth_dir
            .join("cannot-upload-user-commit.json")
            .exists()
    );
}

#[tokio::test]
async fn s3_cloud_standby_never_uploads_invalid_local_config_and_mirrors_remote_standby() {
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
    std::fs::write(&store.mirror.config_path, b"port: [\n").unwrap();
    store.bootstrap_optional(None, true).await.unwrap();
    assert_eq!(
        std::fs::read(&store.mirror.config_path).unwrap(),
        b"port: [\n"
    );
    assert!(
        state
            .lock()
            .unwrap()
            .requests
            .iter()
            .all(|(method, path, _)| *method != Method::PUT || !path.ends_with("config.yaml"))
    );
    {
        let mut state = state.lock().unwrap();
        state.objects.insert(
            "/bucket/tenant/config/config.yaml".into(),
            (
                "\"remote-standby\"".into(),
                Bytes::from_static(b"port: [\n# remote standby\n"),
            ),
        );
    }
    store.bootstrap_optional(None, true).await.unwrap();
    assert_eq!(
        std::fs::read(&store.mirror.config_path).unwrap(),
        b"port: [\n# remote standby\n"
    );
    store
        .save_config(b"port: 8317\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n")
        .await
        .unwrap();
    let state = state.lock().unwrap();
    let (_, _, headers) = state
        .requests
        .iter()
        .rev()
        .find(|(method, path, _)| *method == Method::PUT && path.ends_with("config.yaml"))
        .unwrap();
    assert_eq!(headers[http::header::IF_MATCH], "\"remote-standby\"");
    drop(state);
    stop.cancel();
    server.await.unwrap();
}
#[tokio::test]
async fn s3_application_watcher_publishes_edits_and_deletes_without_mirror_loops() {
    use oxyproxy_api::{
        config::Config,
        runtime::{
            assembly::{Application, ApplicationOptions},
            backends::{Authority, BackendConfig},
            credentials::Credentials,
        },
    };
    use std::time::Duration;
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
    let raw = b"{\n  \"type\": \"codex\", \"access_token\": \"first\", \"number\": 1.00\n}\n";
    {
        let mut peer = state.lock().unwrap();
        for (name, bytes) in [
            ("codex.json", raw.as_slice()),
            ("deleted.json", raw.as_slice()),
            ("broken.json", b"{broken".as_slice()),
            ("array.json", b"[]".as_slice()),
        ] {
            peer.objects.insert(
                format!("/bucket/tenant/auths/{name}"),
                ("\"seed\"".into(), Bytes::copy_from_slice(bytes)),
            );
        }
    }
    let backend = |name: &str| BackendConfig::S3 {
        endpoint: endpoint.clone(),
        bucket: "bucket".into(),
        access_key: "fixture".into(),
        secret_key: "fixture-secret".into(),
        region: "us-east-1".into(),
        prefix: "tenant".into(),
        path_style: true,
        local_path: root.path().join(name),
    };
    let seed = b"port: 8317\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n";
    let app = Application::open(
        Config::parse_yaml(seed).unwrap(),
        backend("one"),
        ApplicationOptions {
            seed: Some(seed.to_vec()),
            local_model: true,
            watch_interval: Duration::from_secs(60),
            log_directory: Some(root.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let authority = app.authority.as_ref().unwrap();
    assert_eq!(
        std::fs::read(authority.auth_dir().join("codex.json")).unwrap(),
        raw
    );
    assert_eq!(app.credentials.as_ref().unwrap().snapshot().len(), 2);
    // Complete the initial immediate watcher tick before advancing its next deadline.
    tokio::task::yield_now().await;
    app.reload().await.unwrap();
    let changed = state.lock().unwrap().changed.clone();
    let edited = b"{ \"access_token\": \"second\", \"type\": \"codex\", \"n\": 1.00 }\n";
    tokio::time::pause();
    std::fs::write(
        authority.config_path(),
        b"port: 8318\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n",
    )
    .unwrap();
    std::fs::remove_file(authority.auth_dir().join("deleted.json")).unwrap();
    std::fs::write(authority.auth_dir().join("codex.json"), edited).unwrap();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    loop {
        let notified = changed.notified();
        let done = {
            let peer = state.lock().unwrap();
            peer.objects
                .get("/bucket/tenant/config/config.yaml")
                .is_some_and(|(_, bytes)| bytes.starts_with(b"port: 8318"))
                && !peer
                    .objects
                    .contains_key("/bucket/tenant/auths/deleted.json")
                && peer
                    .objects
                    .get("/bucket/tenant/auths/codex.json")
                    .is_some_and(|(_, bytes)| bytes.as_ref() == edited)
        };
        if done {
            break;
        }
        notified.await;
    }
    app.reload().await.unwrap();
    assert_eq!(app.config.read().unwrap().value["port"], 8318);
    let follower = Authority::open(backend("two"), transport(), Default::default(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        std::fs::read(follower.auth_dir().join("codex.json")).unwrap(),
        edited
    );
    assert!(!follower.auth_dir().join("deleted.json").exists());
    assert_eq!(
        std::fs::read(follower.auth_dir().join("broken.json")).unwrap(),
        b"{broken"
    );
    assert_eq!(
        Credentials::open(follower.auth_dir().into())
            .unwrap()
            .snapshot()
            .len(),
        1
    );
    state.lock().unwrap().requests.clear();
    app.reload().await.unwrap();
    app.reload().await.unwrap();
    assert!(
        state
            .lock()
            .unwrap()
            .requests
            .iter()
            .all(|(method, _, _)| *method != Method::PUT && *method != Method::DELETE)
    );
    authority
        .save_auth_bytes("uploaded.json", raw)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(authority.auth_dir().join("uploaded.json")).unwrap(),
        raw
    );
    state.lock().unwrap().requests.clear();
    app.reload().await.unwrap();
    assert!(
        state.lock().unwrap().requests.is_empty(),
        "authority mirror writes must not publish themselves"
    );
    // A stale watcher may keep its local edit but must never overwrite a peer's remote config.
    state.lock().unwrap().objects.insert(
        "/bucket/tenant/config/config.yaml".into(),
        (
            "\"peer-winner\"".into(),
            Bytes::from_static(b"port: 9000\n"),
        ),
    );
    std::fs::write(
        authority.config_path(),
        b"port: 8319\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n",
    )
    .unwrap();
    app.reload().await.unwrap();
    assert_eq!(app.config.read().unwrap().value["port"], 8319);
    assert_eq!(
        state.lock().unwrap().objects["/bucket/tenant/config/config.yaml"].1,
        b"port: 9000\n".as_slice()
    );
    app.shutdown().await.unwrap();
    stop.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn s3_successful_publication_retains_concurrent_edit_and_recovers_baseline() {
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
    let store = Arc::new(
        S3Store::new(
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
        .unwrap(),
    );
    store.bootstrap(Some(b"port: 8317\n")).await.unwrap();
    let published = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    state.lock().unwrap().pause_config_put = Some((published.clone(), resume.clone()));
    let writer = store.clone();
    let saving = tokio::spawn(async move { writer.save_config(b"port: 8318\n").await });
    published.notified().await;
    let concurrent = b"port: 8319\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n";
    std::fs::write(&store.mirror.config_path, concurrent).unwrap();
    resume.notify_one();
    assert!(saving.await.unwrap().is_err());
    assert_eq!(
        std::fs::read(&store.mirror.config_path).unwrap(),
        concurrent
    );
    store.save_config(concurrent).await.unwrap();
    assert_eq!(
        state.lock().unwrap().objects["/bucket/tenant/config/config.yaml"].1,
        concurrent.as_slice()
    );
    stop.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn s3_config_put_requires_its_own_strong_etag() {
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
    let key = "/bucket/tenant/config/config.yaml";
    store.bootstrap(Some(b"port: 8317\n")).await.unwrap();
    let previous_etag = state.lock().unwrap().objects[key].0.clone();
    state.lock().unwrap().requests.clear();
    store.save_config(b"port: 8318\n").await.unwrap();
    let published = std::fs::read(&store.mirror.config_path).unwrap();
    assert_eq!(store.mirror.observed_config().unwrap(), published);
    let new_etag = {
        let peer = state.lock().unwrap();
        assert_eq!(peer.requests.len(), 1);
        assert_eq!(peer.requests[0].0, Method::PUT);
        assert_eq!(peer.requests[0].2[http::header::IF_MATCH], previous_etag);
        assert_eq!(peer.objects[key].1.as_ref(), published);
        assert_ne!(peer.objects[key].0, previous_etag);
        peer.objects[key].0.clone()
    };
    for etag in [None, Some(""), Some("W/\"weak\""), Some("\"bad tag\"")] {
        {
            let mut peer = state.lock().unwrap();
            peer.requests.clear();
            peer.omit_put_etag = etag.is_none();
            peer.put_etag = etag.map(|value| HeaderValue::from_static(value));
        }
        let error = store.save_config(b"port: 8320\n").await.unwrap_err();
        assert!(error.to_string().contains("version is unknown"));
        assert_eq!(std::fs::read(&store.mirror.config_path).unwrap(), published);
        assert_eq!(store.mirror.observed_config().unwrap(), published);
        {
            let peer = state.lock().unwrap();
            assert_eq!(
                peer.requests.len(),
                1,
                "must not GET after a successful PUT"
            );
            assert_eq!(peer.requests[0].0, Method::PUT);
            assert_eq!(peer.requests[0].2[http::header::IF_MATCH], new_etag);
            assert_ne!(peer.objects[key].1.as_ref(), published);
        }
        assert!(store.save_config(b"port: 8321\n").await.is_err());
        {
            let mut peer = state.lock().unwrap();
            assert_eq!(peer.requests.len(), 2);
            assert_eq!(peer.requests[1].0, Method::PUT);
            assert_eq!(peer.requests[1].2[http::header::IF_MATCH], new_etag);
            // Reset only the fixture's remote version for the next invalid header.
            peer.objects.insert(
                key.into(),
                (new_etag.clone(), Bytes::copy_from_slice(&published)),
            );
        }
    }
    stop.cancel();
    server.await.unwrap();
}
