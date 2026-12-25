use axum::{Router, body::Body, extract::State, response::Response, routing::any};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Method, StatusCode};
use oxyproxy_api::{
    core::{CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot},
    home::{
        HomeClient, HomeConfig,
        resp::{Connection, Frame},
    },
    providers::antigravity::AntigravityProvider,
    registry::catalog::Catalogs,
    runtime::kv::SetOptions,
    transport::Transport,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
};
use tokio::{
    io::AsyncWriteExt,
    sync::{mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;

const MODEL: &str = "gemini-3.1-flash-lite";
const HINT: &str = "cpa:antigravity:credits-hint:probe:epoch-1";
const BALANCE: &str = "cpa:antigravity:credits-balance:probe:epoch-1";
const PAUSE: &str = "cpa:antigravity:tos-pause:until";
const TOS: &str = r#"{"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"TOS_VIOLATION"}]}}"#;

struct CasPause {
    ordinal: usize,
    entered: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}
#[derive(Default)]
struct KvState {
    values: Mutex<HashMap<String, Bytes>>,
    lock_failure: AtomicU8,
    cas_failure: AtomicU8,
    cas_count: AtomicUsize,
    pause: Mutex<Option<CasPause>>,
}
struct HomePeer {
    client: Arc<HomeClient>,
    state: Arc<KvState>,
    events: mpsc::UnboundedReceiver<Vec<Bytes>>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for HomePeer {
    fn drop(&mut self) {
        self.stop.cancel();
        self.client.close();
        self.task.abort();
    }
}
impl HomePeer {
    async fn new() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = HomeClient::new(
            HomeConfig::new(listener.local_addr().unwrap().to_string()),
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        let state = Arc::new(KvState::default());
        let peer_state = state.clone();
        let stop = CancellationToken::new();
        let peer_stop = stop.clone();
        let (events, received) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let mut clients = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! { _ = peer_stop.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
                let state = peer_state.clone();
                let events = events.clone();
                let stop = peer_stop.clone();
                clients.spawn(async move {
                    let mut connection = Connection::new(socket);
                    loop {
                        let frame = tokio::select! { _ = stop.cancelled() => break, frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => break } };
                        let Frame::Array(Some(args)) = frame else { panic!("expected command") };
                        let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                        if args[0] == "CAS" && args[1].starts_with(b"cpa:antigravity:credits-") {
                            let ordinal = state.cas_count.fetch_add(1, Ordering::SeqCst) + 1;
                            let pause = {
                                let mut pause = state.pause.lock().unwrap();
                                if pause.as_ref().is_some_and(|pause| pause.ordinal == ordinal) { pause.take() } else { None }
                            };
                            if let Some(pause) = pause {
                                pause.entered.send(()).unwrap();
                                pause.resume.await.unwrap();
                            }
                        }
                        let wire = {
                            let mut values = state.values.lock().unwrap();
                            let key = String::from_utf8_lossy(&args[1]).into_owned();
                            match args[0].as_ref() {
                                b"GET" if args[1].starts_with(b"{") => {
                                    let request: Value = serde_json::from_slice(&args[1]).unwrap();
                                    assert_eq!(request["type"], "aicode-token");
                                    bulk(Some(json!({"access_token":"aicode-test-token","expires_in":3600,
                                        "verified_access_token_sha256":request["access_token_sha256"]}).to_string().as_bytes()))
                                }
                                b"GET" => bulk(values.get(&key).map(Bytes::as_ref)),
                                b"SET" => {
                                    let is_lock = key.contains("credits-refresh-lock");
                                    match if is_lock { state.lock_failure.load(Ordering::SeqCst) } else { 0 } {
                                        1 => b"$-1\r\n".to_vec(),
                                        2 => b"-ERR throttle unavailable\r\n".to_vec(),
                                        _ if args.iter().any(|arg| arg == "NX") && values.contains_key(&key) => b"$-1\r\n".to_vec(),
                                        _ => { values.insert(key, args[2].clone()); b"+OK\r\n".to_vec() }
                                    }
                                }
                                b"CAS" if !key.starts_with("cpa:antigravity:credits-") => {
                                    let expected = if args[2] == "1" { Some(&args[3]) } else { None };
                                    if values.get(&key) == expected {
                                        values.insert(key, args[4].clone()); b":1\r\n".to_vec()
                                    } else { b":0\r\n".to_vec() }
                                }
                                b"CAS" => match state.cas_failure.load(Ordering::SeqCst) {
                                    1 => b":0\r\n".to_vec(),
                                    2 => b"-ERR unknown command CAS\r\n".to_vec(),
                                    3 => b"-ERR unavailable\r\n".to_vec(),
                                    _ => {
                                        assert_eq!(args[2], "1");
                                        assert_eq!(&args[5..], &[Bytes::from_static(b"PX"), Bytes::from_static(b"1800000")]);
                                        if values.get(&key) == Some(&args[3]) {
                                            values.insert(key, args[4].clone()); b":1\r\n".to_vec()
                                        } else { b":0\r\n".to_vec() }
                                    }
                                },
                                b"DEL" => { values.remove(&key); b":1\r\n".to_vec() }
                                _ => panic!("unexpected command {args:?}"),
                            }
                        };
                        connection.stream.write_all(&wire).await.unwrap();
                        let _ = events.send(args);
                    }
                });
            }
            clients.abort_all();
            while clients.join_next().await.is_some() {}
        });
        Self {
            client,
            state,
            events: received,
            stop,
            task,
        }
    }
    async fn set(&self, key: &str, value: &Value) {
        assert!(
            self.client
                .kv_set(
                    key,
                    value.to_string().as_bytes(),
                    SetOptions::default(),
                    &CancellationToken::new()
                )
                .await
                .unwrap()
        );
    }
    async fn event(&mut self, command: &str, key: &str) -> Vec<Bytes> {
        loop {
            let args = self.events.recv().await.unwrap();
            if args[0] == command && args[1] == key {
                return args;
            }
        }
    }
}
fn bulk(value: Option<&[u8]>) -> Vec<u8> {
    let Some(value) = value else {
        return b"$-1\r\n".to_vec();
    };
    let mut result = format!("${}\r\n", value.len()).into_bytes();
    result.extend_from_slice(value);
    result.extend_from_slice(b"\r\n");
    result
}
#[derive(Debug)]
struct ProbeCall {
    path: String,
    headers: HeaderMap,
    body: Bytes,
    reply: oneshot::Sender<(StatusCode, String)>,
}
struct Upstream {
    base: String,
    calls: mpsc::UnboundedReceiver<ProbeCall>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Upstream {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Upstream {
    async fn new() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (send, calls) = mpsc::unbounded_channel::<ProbeCall>();
        let app = Router::new().route("/{*path}", any(async |State(send): State<mpsc::UnboundedSender<ProbeCall>>, request: http::Request<Body>| {
            let (parts, body) = request.into_parts();
            if parts.uri.path().ends_with(":generateContent") || parts.uri.path().ends_with(":streamGenerateContent") {
                let value = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}]}});
                let streaming = parts.uri.path().ends_with(":streamGenerateContent");
                return Response::builder().header("content-type", if streaming { "text/event-stream" } else { "application/json" }).body(Body::from(if streaming { format!("data: {value}\n\n") } else { value.to_string() })).unwrap();
            }
            let body = axum::body::to_bytes(body, 1 << 20).await.unwrap();
            let (reply, result) = oneshot::channel();
            send.send(ProbeCall { path: parts.uri.path().into(), headers: parts.headers, body, reply }).unwrap();
            let (status, body) = result.await.unwrap();
            Response::builder().status(status).header("content-type", "application/json").body(Body::from(body)).unwrap()
        })).with_state(send);
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { base, calls, task }
    }
}
fn fixture(
    home: &HomePeer,
    upstream: &Upstream,
    config: Value,
    cooling_disabled: bool,
) -> (
    AntigravityProvider,
    Arc<CredentialSnapshot>,
    Arc<RequestContext>,
) {
    let provider = AntigravityProvider::new(
        Arc::new(Transport::new(Default::default()).unwrap()),
        None,
        Arc::new(config),
        Arc::new(Catalogs::embedded().unwrap()),
        Some(home.client.clone()),
    );
    let credential = Arc::new(CredentialSnapshot {
        id: "probe".into(),
        provider: "antigravity".into(),
        registration_epoch: 1,
        metadata: BTreeMap::from([
            ("access_token".into(), json!("fixture-token")),
            ("project_id".into(), json!("fixture-project")),
            ("base_url".into(), json!(upstream.base)),
            ("paid_tier".into(), json!("free-tier")),
            ("disable_cooling".into(), json!(cooling_disabled)),
        ]),
        attributes: BTreeMap::from([
            ("header:x-custom-probe".into(), "preserved".into()),
            (
                "header:x-cli-proxy-antigravity-project".into(),
                "must-not-leak".into(),
            ),
        ]),
        ..Default::default()
    });
    let context = Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "probe".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: MODEL.into(),
        route: "/v1/chat/completions".into(),
        source_format: "gemini".into(),
        target_format: "antigravity".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "probe".into(),
        client_key_hash: None,
        request_capture: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
    });
    (provider, credential, context)
}
fn request() -> ExecutionRequest {
    let payload =
        Bytes::from_static(br#"{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}"#);
    ExecutionRequest {
        model: MODEL.into(),
        payload: payload.clone(),
        original_payload: payload,
        source_format: "gemini".into(),
        response_format: "gemini".into(),
        stream: false,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1/chat/completions".into(),
        headers: HeaderMap::new(),
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}
fn unavailable_hint() -> Value {
    json!({"Known":true,"Available":false,"CreditAmount":0,"MinCreditAmount":1,
        "UpdatedAt":(chrono::Utc::now() - chrono::Duration::seconds(601)).to_rfc3339()})
}
fn balance(version: &str, amount: u32) -> Value {
    json!({"Known":true,"CreditAmount":amount,"MinCreditAmount":1,"write_version":version})
}

#[tokio::test]
async fn home_cleanup_cas_races_preserve_concurrent_refresh_at_each_transition() {
    for ordinal in 1..=3 {
        let home = HomePeer::new().await;
        let upstream = Upstream::new().await;
        let (provider, credential, mut context) = fixture(
            &home,
            &upstream,
            json!({"quota-exceeded":{"antigravity-credits":true}}),
            true,
        );
        Arc::make_mut(&mut context).antigravity_credits = true;
        let cancel = CancellationToken::new();
        let prepared = provider
            .prepare(
                request(),
                credential.clone(),
                context.clone(),
                cancel.clone(),
            )
            .await
            .unwrap();
        home.set(HINT, &unavailable_hint()).await;
        home.set(BALANCE, &balance("old", 10)).await;
        let (entered, race) = oneshot::channel();
        let (resume, paused) = oneshot::channel();
        *home.state.pause.lock().unwrap() = Some(CasPause {
            ordinal,
            entered,
            resume: paused,
        });
        let executing = tokio::spawn(async move {
            provider
                .execute(prepared, credential, context, cancel)
                .await
        });
        race.await.unwrap();
        // A real second Home connection publishes hint first, exactly as a concurrent refresh does.
        let fresh_hint = json!({"Known":true,"Available":true,"CreditAmount":25,"MinCreditAmount":1,"UpdatedAt":chrono::Utc::now().to_rfc3339()});
        let fresh_balance = balance("new", 25);
        home.set(HINT, &fresh_hint).await;
        home.set(BALANCE, &fresh_balance).await;
        resume.send(()).unwrap();
        assert!(executing.await.unwrap().is_ok());
        assert_eq!(
            home.client
                .kv_get(HINT, &CancellationToken::new())
                .await
                .unwrap()
                .unwrap(),
            fresh_hint.to_string()
        );
        assert_eq!(
            home.client
                .kv_get(BALANCE, &CancellationToken::new())
                .await
                .unwrap()
                .unwrap(),
            fresh_balance.to_string()
        );
    }
}

#[tokio::test]
async fn home_cleanup_rejects_unsupported_failed_and_unversioned_cas_without_resurrecting_balance()
{
    for mode in 0..=3 {
        let home = HomePeer::new().await;
        let upstream = Upstream::new().await;
        let (provider, credential, mut context) = fixture(
            &home,
            &upstream,
            json!({"quota-exceeded":{"antigravity-credits":true}}),
            true,
        );
        Arc::make_mut(&mut context).antigravity_credits = true;
        let cancel = CancellationToken::new();
        let prepared = provider
            .prepare(
                request(),
                credential.clone(),
                context.clone(),
                cancel.clone(),
            )
            .await
            .unwrap();
        let hint = unavailable_hint();
        let old_balance = balance(if mode == 0 { "" } else { "versioned" }, 10);
        home.set(HINT, &hint).await;
        home.set(BALANCE, &old_balance).await;
        home.state.cas_failure.store(mode, Ordering::SeqCst);
        assert!(
            provider
                .execute(prepared, credential, context, cancel)
                .await
                .is_ok()
        );
        assert_eq!(
            home.client
                .kv_get(HINT, &CancellationToken::new())
                .await
                .unwrap()
                .unwrap(),
            hint.to_string()
        );
        assert_eq!(
            home.client
                .kv_get(BALANCE, &CancellationToken::new())
                .await
                .unwrap()
                .unwrap(),
            old_balance.to_string()
        );
        assert_eq!(
            home.state.cas_count.load(Ordering::SeqCst),
            usize::from(mode != 0)
        );
    }
}

#[tokio::test]
async fn home_refresh_throttle_rejection_or_failure_does_not_launch_or_locally_throttle_probe() {
    for mode in [1, 2] {
        let mut home = HomePeer::new().await;
        let mut upstream = Upstream::new().await;
        let (provider, credential, context) = fixture(
            &home,
            &upstream,
            json!({"quota-exceeded":{"antigravity-credits":true}}),
            false,
        );
        home.state.lock_failure.store(mode, Ordering::SeqCst);
        provider
            .prepare(
                request(),
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(upstream.calls.try_recv().is_err());
        home.state.lock_failure.store(0, Ordering::SeqCst);
        provider
            .prepare(request(), credential, context, CancellationToken::new())
            .await
            .unwrap();
        let call = upstream.calls.recv().await.unwrap();
        assert_eq!(call.path, "/v1internal:loadCodeAssist");
        assert_eq!(call.headers["x-custom-probe"], "preserved");
        assert!(!call.headers.contains_key("x-cli-proxy-antigravity-project"));
        assert_eq!(
            serde_json::from_slice::<Value>(&call.body).unwrap(),
            json!({"metadata":{"ideType":"ANTIGRAVITY"},"mode":"FULL_ELIGIBILITY_CHECK"})
        );
        call.reply.send((StatusCode::OK, json!({"paidTier":{"availableCredits":[{"creditType":"GOOGLE_ONE_AI","creditAmount":"9","minimumCreditAmountForUsage":"1"}]}}).to_string())).unwrap();
        home.event("SET", BALANCE).await;
        let hint: Value = serde_json::from_slice(
            &home
                .client
                .kv_get(HINT, &CancellationToken::new())
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(hint["Available"], true);
    }
}

#[tokio::test]
async fn bounded_unsuccessful_load_probes_arm_only_authoritative_tos_pause() {
    // Tiny positive windows expire between cases; the final case checks the foreground gate.
    for (mode, status, body, window) in [
        ("v1internal", StatusCode::FORBIDDEN, TOS.to_owned(), "1ns"),
        ("v1internal", StatusCode::OK, TOS.to_owned(), "1ns"),
        ("v1internal", StatusCode::OK, TOS.to_owned(), "1h"),
    ] {
        let mut home = HomePeer::new().await;
        let mut upstream = Upstream::new().await;
        let (provider, credential, context) = fixture(
            &home,
            &upstream,
            json!({"quota-exceeded":{"antigravity-credits":true},"antigravity":{"aicode-endpoint-mode":mode,"tos-pause-window":window}}),
            false,
        );
        provider
            .prepare(
                request(),
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let call = upstream.calls.recv().await.unwrap();
        assert_eq!(call.path, "/v1internal:loadCodeAssist");
        call.reply.send((status, body)).unwrap();
        let pause = home.event("SET", PAUSE).await;
        assert_eq!(
            &pause[3..],
            &[
                Bytes::from_static(b"EX"),
                Bytes::from(if window == "1h" { "3605" } else { "6" })
            ]
        );
        assert!(
            std::str::from_utf8(&pause[2])
                .unwrap()
                .parse::<i64>()
                .unwrap()
                > 0
        );
        assert!(!home.state.values.lock().unwrap().contains_key(HINT));
        assert!(!home.state.values.lock().unwrap().contains_key(BALANCE));
        assert!(
            upstream.calls.try_recv().is_err(),
            "terminal quota probe must not fall back"
        );
        if window == "1h" {
            let error = provider
                .prepare(request(), credential, context, CancellationToken::new())
                .await
                .err()
                .expect("pool pause must reject preparation");
            assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(error.request_scoped);
            assert!(!error.credential_scoped);
            assert_eq!(
                serde_json::from_slice::<Value>(&error.body).unwrap()["error"]["code"],
                "antigravity_tos_pool_paused"
            );
        }
    }
}

#[tokio::test]
async fn paid_completion_recovers_the_exact_home_balance_and_hint() {
    for mode in ["unary", "stream", "terminal-cancel"] {
        let home = HomePeer::new().await;
        let upstream = Upstream::new().await;
        let (provider, credential, mut context) = fixture(
            &home,
            &upstream,
            json!({"quota-exceeded":{"antigravity-credits":true}}),
            true,
        );
        let cancel = CancellationToken::new();
        let hint = unavailable_hint();
        let old_balance = balance("versioned", 10);
        home.set(HINT, &hint).await;
        home.set(BALANCE, &old_balance).await;
        let prepared = provider
            .prepare(
                request(),
                credential.clone(),
                context.clone(),
                cancel.clone(),
            )
            .await
            .unwrap();
        let response = provider
            .execute(
                prepared,
                credential.clone(),
                context.clone(),
                cancel.clone(),
            )
            .await
            .unwrap();
        axum::body::to_bytes(response.body, 1 << 20).await.unwrap();
        assert_eq!(
            home.state.values.lock().unwrap().get(BALANCE).unwrap(),
            &Bytes::from(old_balance.to_string())
        );
        assert_eq!(
            home.state.values.lock().unwrap().get(HINT).unwrap(),
            &Bytes::from(hint.to_string())
        );
        Arc::make_mut(&mut context).antigravity_credits = true;
        let mut request = request();
        request.stream = mode != "unary";
        let prepared = provider
            .prepare(request, credential.clone(), context.clone(), cancel.clone())
            .await
            .unwrap();
        let response = provider
            .execute(prepared, credential, context, cancel.clone())
            .await
            .unwrap();
        let mut body = response.body.into_data_stream();
        let terminal = body.next().await.unwrap().unwrap();
        assert!(String::from_utf8_lossy(&terminal).contains("STOP"));
        if mode != "unary" {
            assert_eq!(
                home.state.values.lock().unwrap().get(BALANCE).unwrap(),
                &Bytes::from(old_balance.to_string())
            );
        }
        if mode == "terminal-cancel" {
            cancel.cancel();
        }
        while let Some(chunk) = body.next().await {
            chunk.unwrap();
        }
        assert_eq!(
            home.client
                .kv_get(BALANCE, &CancellationToken::new())
                .await
                .unwrap()
                .unwrap(),
            "null"
        );
        let hint: Value = serde_json::from_slice(
            &home
                .client
                .kv_get(HINT, &CancellationToken::new())
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(hint["Known"], false);
        assert_eq!(home.state.cas_count.load(Ordering::SeqCst), 3);
    }
}
