//! Consumer regressions against CPA 1c0d1cd5 session/reasoning replay contracts.
use axum::{Router, routing::post};
use base64::{Engine, engine::general_purpose::URL_SAFE};
use bytes::Bytes;
use http::StatusCode;
use http_body_util::BodyExt;
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, PreparedExecution, RequestContext,
    },
    home::{
        HomeClient, HomeConfig,
        resp::{Connection, Frame},
    },
    providers::codex::{CodexProvider, request_from_value},
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

fn provider(home: Option<Arc<HomeClient>>) -> CodexProvider {
    CodexProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        home,
    )
}
fn credential(base: &str) -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: "codex-replay-fixture".into(),
        provider: "codex".into(),
        registration_epoch: 3,
        generation: 4,
        credential_version: 1,
        attributes: BTreeMap::from([
            ("api_key".into(), "fixture-key".into()),
            ("base_url".into(), base.into()),
        ]),
        ..Default::default()
    })
}
fn context(source: &str, caller: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "codex-replay-session".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: Default::default(),
        requested_model: "gpt-5.4".into(),
        route: "/v1/responses".into(),
        source_format: source.into(),
        target_format: "codex".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: caller.into(),
        client_key_hash: None,
        request_capture: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
    })
}
fn request(source: &str, body: Value, session: Option<&str>) -> ExecutionRequest {
    let mut request = request_from_value(
        "gpt-5.4",
        serde_json::to_vec(&body).unwrap().into(),
        source.into(),
        source.into(),
        false,
    );
    if let Some(session) = session {
        request
            .headers
            .insert("session-id", session.parse().unwrap());
    }
    request
}
async fn prepare(
    provider: &CodexProvider,
    request: ExecutionRequest,
    credential: Arc<CredentialSnapshot>,
    context: Arc<RequestContext>,
) -> Result<PreparedExecution, ExecutionError> {
    provider
        .prepare(request, credential, context, CancellationToken::new())
        .await
}
fn body(prepared: &PreparedExecution) -> Value {
    serde_json::from_slice(&prepared.translated_payload).unwrap()
}
fn baseline(body: &Value) -> &str {
    body.pointer("/input/0/content/0/text")
        .and_then(Value::as_str)
        .unwrap()
}
fn instruction(mode: &str, instructions: Option<&str>) -> Value {
    let mut body =
        json!({"input":"hello","client_metadata":{"cpa_session_instructions":mode,"other":"kept"}});
    if let Some(instructions) = instructions {
        body["instructions"] = json!(instructions);
    }
    body
}
#[tokio::test]
async fn starts_pin_first_baseline_and_reuse_restores_without_forwarding_marker() {
    let provider = provider(None);
    let auth = credential("http://127.0.0.1:1");
    let caller = context("openai-response", "authenticated-caller");
    let first = prepare(
        &provider,
        request(
            "openai-response",
            instruction("start", Some("private baseline")),
            Some("session-a"),
        ),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    let first = body(&first);
    assert_eq!(baseline(&first), "private baseline");
    assert_eq!(first["instructions"], "");
    assert_eq!(first["client_metadata"]["other"], "kept");
    assert!(
        first["client_metadata"]
            .get("cpa_session_instructions")
            .is_none()
    );
    let second = prepare(
        &provider,
        request(
            "openai-response",
            instruction("start", Some("per-turn override")),
            Some("session-a"),
        ),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    assert_eq!(baseline(&body(&second)), "private baseline");
    assert_eq!(body(&second)["instructions"], "per-turn override");
    let reused = prepare(
        &provider,
        request(
            "openai-response",
            instruction("reuse", None),
            Some("session-a"),
        ),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    assert_eq!(baseline(&body(&reused)), "private baseline");
    for (caller, session) in [
        ("another-caller", "session-a"),
        ("authenticated-caller", "session-b"),
    ] {
        let error = prepare(
            &provider,
            request("openai-response", instruction("reuse", None), Some(session)),
            auth.clone(),
            context("openai-response", caller),
        )
        .await
        .unwrap_err();
        assert_eq!(error.status, StatusCode::CONFLICT);
        assert!(error.request_scoped && !error.credential_scoped);
    }
}

#[tokio::test]
async fn standalone_application_reload_preserves_instruction_baseline() {
    use oxyproxy_api::{
        config::Config,
        runtime::{
            assembly::{Application, ApplicationOptions},
            backends::BackendConfig,
        },
    };
    let (seen, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let router = Router::new().route("/responses", post(move |body: Bytes| {
        let seen = seen.clone();
        async move {
            seen.send(serde_json::from_slice::<Value>(&body).unwrap()).unwrap();
            ([ ("content-type", "text/event-stream") ], "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"reload\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n")
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let directory = tempfile::tempdir().unwrap();
    let auth_dir = directory.path().join("auth");
    let config_path = directory.path().join("config.yaml");
    let bytes = serde_json::to_vec(&json!({
        "port":0,"auth-dir":auth_dir,"plugins":{"enabled":false},
        "codex-api-key":[{"api-key":"fixture-key","base-url":base,"proxy-url":"direct","models":[{"name":"gpt-5.4"}]}]
    })).unwrap();
    std::fs::write(&config_path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path,
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for mode in ["start", "reuse"] {
        let response = app
            .coordinator
            .execute(
                request(
                    "openai-response",
                    instruction(mode, (mode == "start").then_some("reload baseline")),
                    Some("reload-session"),
                ),
                context("openai-response", "reload-caller"),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        response.body.collect().await.unwrap();
        assert_eq!(baseline(&requests.recv().await.unwrap()), "reload baseline");
        if mode == "start" {
            app.reload().await.unwrap();
        }
    }
    app.shutdown().await.unwrap();
    server.abort();
}
#[tokio::test]
async fn marker_rejects_ambiguous_mode_or_headers_and_never_uses_affinity_as_identity() {
    let provider = provider(None);
    let auth = credential("http://127.0.0.1:1");
    let mut affinity = (*context("openai-response", "caller")).clone();
    affinity.session_id = Some("client-affinity-not-an-explicit-header".into());
    let cases = [
        (
            instruction("start", Some("baseline")),
            None,
            Arc::new(affinity),
        ),
        (
            instruction("start", Some("baseline")),
            Some("session"),
            context("openai-response", ""),
        ),
        (
            instruction("start", None),
            Some("session"),
            context("openai-response", "caller"),
        ),
        (
            instruction("unknown", Some("baseline")),
            Some("session"),
            context("openai-response", "caller"),
        ),
        (
            json!({"input":[],"client_metadata":{"cpa_session_instructions":null}}),
            Some("session"),
            context("openai-response", "caller"),
        ),
    ];
    for (value, session, caller) in cases {
        let error = prepare(
            &provider,
            request("openai-response", value, session),
            auth.clone(),
            caller,
        )
        .await
        .unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.request_scoped);
    }
    let mut ambiguous = request(
        "openai-response",
        instruction("start", Some("baseline")),
        Some("one"),
    );
    ambiguous
        .headers
        .insert("x-session-id", "two".parse().unwrap());
    assert_eq!(
        prepare(
            &provider,
            ambiguous,
            auth.clone(),
            context("openai-response", "caller")
        )
        .await
        .unwrap_err()
        .status,
        StatusCode::BAD_REQUEST
    );
    let mut duplicate = request("openai-response", json!({}), Some("session"));
    duplicate.payload = Bytes::from_static(br#"{"input":[],"instructions":"base","client_metadata":{"cpa_session_instructions":"start","cpa_session_instructions":"reuse"}}"#);
    assert_eq!(
        prepare(
            &provider,
            duplicate,
            auth,
            context("openai-response", "caller")
        )
        .await
        .unwrap_err()
        .status,
        StatusCode::BAD_REQUEST
    );
}
#[tokio::test(start_paused = true)]
async fn instruction_readonly_paths_strip_without_creating_or_refreshing_baselines() {
    let provider = provider(None);
    let auth = credential("http://127.0.0.1:1");
    let caller = context("openai-response", "caller");
    for compact in [false, true] {
        let mut readonly = request(
            "openai-response",
            instruction("start", Some("not-a-baseline")),
            Some("readonly"),
        );
        if compact {
            readonly.path = "/v1/responses/compact".into();
        } else {
            readonly.operation = "count_tokens".into();
        }
        let prepared = prepare(&provider, readonly, auth.clone(), caller.clone())
            .await
            .unwrap();
        assert!(
            body(&prepared)["client_metadata"]
                .get("cpa_session_instructions")
                .is_none()
        );
    }
    assert_eq!(
        prepare(
            &provider,
            request(
                "openai-response",
                instruction("reuse", None),
                Some("readonly")
            ),
            auth.clone(),
            caller.clone()
        )
        .await
        .unwrap_err()
        .status,
        StatusCode::CONFLICT
    );
    prepare(
        &provider,
        request(
            "openai-response",
            instruction("start", Some("expires")),
            Some("ttl"),
        ),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    tokio::time::advance(Duration::from_secs(24 * 3600 - 1)).await;
    prepare(
        &provider,
        request("openai-response", instruction("reuse", None), Some("ttl")),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(
        prepare(
            &provider,
            request("openai-response", instruction("reuse", None), Some("ttl")),
            auth,
            caller
        )
        .await
        .unwrap_err()
        .status,
        StatusCode::CONFLICT
    );
}
#[tokio::test]
async fn concurrent_sessions_and_simultaneous_starts_do_not_replace_baselines() {
    let provider = Arc::new(provider(None));
    let auth = credential("http://127.0.0.1:1");
    let caller = context("openai-response", "caller");
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..8 {
        let (provider, auth, caller) = (provider.clone(), auth.clone(), caller.clone());
        tasks.spawn(async move {
            let value = format!("baseline-{index}");
            let prepared = prepare(
                &provider,
                request(
                    "openai-response",
                    instruction("start", Some(&value)),
                    Some("race"),
                ),
                auth,
                caller,
            )
            .await
            .unwrap();
            baseline(&body(&prepared)).to_owned()
        });
    }
    let winner = tasks.join_next().await.unwrap().unwrap();
    while let Some(result) = tasks.join_next().await {
        assert_eq!(result.unwrap(), winner);
    }
    for index in 0..4 {
        let session = format!("isolated-{index}");
        let baseline = format!("instruction-{index}");
        prepare(
            &provider,
            request(
                "openai-response",
                instruction("start", Some(&baseline)),
                Some(&session),
            ),
            auth.clone(),
            caller.clone(),
        )
        .await
        .unwrap();
        let restored = prepare(
            &provider,
            request(
                "openai-response",
                instruction("reuse", None),
                Some(&session),
            ),
            auth.clone(),
            caller.clone(),
        )
        .await
        .unwrap();
        assert_eq!(body(&restored)["input"][0]["content"][0]["text"], baseline);
    }
}
fn signature() -> String {
    let mut bytes = [0_u8; 73];
    bytes[0] = 0x80;
    for (index, byte) in bytes.iter_mut().enumerate().skip(9) {
        *byte = index as u8;
    }
    URL_SAFE.encode(bytes)
}
fn claude_turns() -> (Value, Value) {
    (
        json!({"model":"gpt-5.4","max_tokens":128,"messages":[{"role":"user","content":"hello"}]}),
        json!({"model":"gpt-5.4","max_tokens":128,"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":"answer"},{"role":"user","content":"continue"}]}),
    )
}
async fn upstream() -> (String, Arc<AtomicBool>, tokio::task::JoinHandle<()>) {
    let reject = Arc::new(AtomicBool::new(false));
    let flag = reject.clone();
    let app = Router::new().route("/responses", post(move || { let flag = flag.clone(); async move {
        if flag.load(Ordering::SeqCst) { return (StatusCode::BAD_REQUEST, [("content-type", "application/json")], json!({"error":{"code":"invalid_encrypted_content","message":"invalid encrypted content"}}).to_string()); }
        let event = json!({"type":"response.completed","response":{"id":"response-replay","status":"completed","model":"gpt-5.4","output":[{"type":"reasoning","encrypted_content":signature(),"summary":[]},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}});
        (StatusCode::OK, [("content-type", "text/event-stream")], format!("data: {event}\n\n"))
    }}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (base, reject, task)
}
async fn complete(
    provider: &CodexProvider,
    prepared: PreparedExecution,
    auth: Arc<CredentialSnapshot>,
    context: Arc<RequestContext>,
) {
    let response = provider
        .execute(prepared, auth, context, CancellationToken::new())
        .await
        .unwrap();
    response.body.collect().await.unwrap();
}
fn reasoning_count(body: &Value) -> usize {
    body["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["type"] == "reasoning")
        .count()
}
#[tokio::test]
async fn completed_claude_reasoning_is_replayed_only_at_matching_anchor_and_scope() {
    let (base, _, task) = upstream().await;
    let provider = provider(None);
    let auth = credential(&base);
    let caller = context("claude", "caller");
    let (first, next) = claude_turns();
    let prepared = prepare(
        &provider,
        request("claude", first, Some("conversation")),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    complete(&provider, prepared, auth.clone(), caller.clone()).await;
    let replayed = prepare(
        &provider,
        request("claude", next.clone(), Some("conversation")),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    let replayed = body(&replayed);
    assert_eq!(reasoning_count(&replayed), 1);
    let items = replayed["input"].as_array().unwrap();
    let index = items
        .iter()
        .position(|item| item["type"] == "reasoning")
        .unwrap();
    assert_eq!(items[index]["encrypted_content"], signature());
    assert_eq!(items[index + 1]["role"], "assistant");
    let mut other_account = (*auth).clone();
    other_account
        .metadata
        .insert("account_id".into(), json!("different-account"));
    let mut other_generation = (*auth).clone();
    other_generation.generation += 1;
    for (caller, session, auth) in [
        (
            context("claude", "other-caller"),
            "conversation",
            auth.clone(),
        ),
        (caller.clone(), "other-conversation", auth.clone()),
        (caller.clone(), "conversation", Arc::new(other_account)),
        (caller.clone(), "conversation", Arc::new(other_generation)),
    ] {
        let prepared = prepare(
            &provider,
            request("claude", next.clone(), Some(session)),
            auth,
            caller,
        )
        .await
        .unwrap();
        assert_eq!(reasoning_count(&body(&prepared)), 0);
    }
    let mut branch = next.clone();
    branch["messages"][0]["content"] = json!("different prompt");
    assert_eq!(
        reasoning_count(&body(
            &prepare(
                &provider,
                request("claude", branch, Some("conversation")),
                auth.clone(),
                caller.clone()
            )
            .await
            .unwrap()
        )),
        0
    );
    let native = json!({"input":[{"role":"user","content":"hello"},{"role":"assistant","content":"answer"}]});
    assert_eq!(
        reasoning_count(&body(
            &prepare(
                &provider,
                request("openai-response", native, Some("conversation")),
                auth.clone(),
                context("openai-response", "caller")
            )
            .await
            .unwrap()
        )),
        0
    );
    let mut readonly = request("claude", next, Some("conversation"));
    readonly.operation = "count_tokens".into();
    assert_eq!(
        reasoning_count(&body(
            &prepare(&provider, readonly, auth, caller).await.unwrap()
        )),
        0
    );
    task.abort();
}
#[tokio::test]
async fn payload_filters_apply_to_restored_claude_reasoning() {
    let (base, _, task) = upstream().await;
    let provider = CodexProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        None,
        Arc::new(json!({"payload":{"filter":[{
            "models":[{"name":"*"}],
            "params":["input.#(type==\"reasoning\")#"]
        }]}})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    );
    let auth = credential(&base);
    let caller = context("claude", "caller");
    let (first, next) = claude_turns();
    let prepared = prepare(
        &provider,
        request("claude", first, Some("conversation")),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    complete(&provider, prepared, auth.clone(), caller.clone()).await;
    let prepared = prepare(
        &provider,
        request("claude", next, Some("conversation")),
        auth,
        caller,
    )
    .await
    .unwrap();
    let outbound = body(&prepared);
    assert_eq!(reasoning_count(&outbound), 0);
    assert!(
        outbound["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| { item["role"] == "assistant" && item["content"][0]["text"] == "answer" })
    );
    task.abort();
}

#[tokio::test]
async fn invalid_encrypted_content_rejection_invalidates_completed_replay() {
    let (base, reject, task) = upstream().await;
    let provider = provider(None);
    let auth = credential(&base);
    let caller = context("claude", "caller");
    let (first, next) = claude_turns();
    let prepared = prepare(
        &provider,
        request("claude", first, Some("conversation")),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    complete(&provider, prepared, auth.clone(), caller.clone()).await;
    let prepared = prepare(
        &provider,
        request("claude", next.clone(), Some("conversation")),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    assert_eq!(reasoning_count(&body(&prepared)), 1);
    reject.store(true, Ordering::SeqCst);
    let error = match provider
        .execute(
            prepared,
            auth.clone(),
            caller.clone(),
            CancellationToken::new(),
        )
        .await
    {
        Ok(_) => panic!("upstream signature rejection was lost"),
        Err(error) => error,
    };
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    let prepared = prepare(
        &provider,
        request("claude", next, Some("conversation")),
        auth,
        caller,
    )
    .await
    .unwrap();
    assert_eq!(reasoning_count(&body(&prepared)), 0);
    task.abort();
}

async fn home_peer() -> (
    Arc<HomeClient>,
    Arc<AtomicBool>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = HomeConfig::new(listener.local_addr().unwrap().to_string());
    config.cluster_discovery = false;
    let home = HomeClient::new(
        config,
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
    );
    let entries = Arc::new(Mutex::new(HashMap::<Bytes, Bytes>::new()));
    let reject = Arc::new(AtomicBool::new(false));
    let rejection = reject.clone();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let task = tokio::spawn(async move {
        let mut peers = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! { _ = cancel.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
            let (entries, reject) = (entries.clone(), rejection.clone());
            peers.spawn(async move {
                let mut connection = Connection::new(socket);
                while let Ok(Frame::Array(Some(args))) = connection.receive().await {
                    let args: Vec<Bytes> = args
                        .into_iter()
                        .map(|arg| arg.bytes().unwrap().unwrap())
                        .collect();
                    let response = if reject.load(Ordering::SeqCst) {
                        b"-ERR unavailable\r\n".to_vec()
                    } else {
                        let mut entries = entries.lock().unwrap();
                        match args[0].as_ref() {
                            b"GET" => match entries.get(&args[1]) {
                                Some(value) => {
                                    let mut response = format!("${}\r\n", value.len()).into_bytes();
                                    response.extend_from_slice(value);
                                    response.extend_from_slice(b"\r\n");
                                    response
                                }
                                None => b"$-1\r\n".to_vec(),
                            },
                            b"SET" => {
                                if args.iter().any(|v| v.as_ref() == b"NX")
                                    && entries.contains_key(&args[1])
                                {
                                    b"$-1\r\n".to_vec()
                                } else {
                                    entries.insert(args[1].clone(), args[2].clone());
                                    b"+OK\r\n".to_vec()
                                }
                            }
                            b"CAS" => {
                                let expected = if args[2].as_ref() == b"1" {
                                    Some(&args[3])
                                } else {
                                    None
                                };
                                if entries.get(&args[1]) == expected {
                                    entries.insert(args[1].clone(), args[4].clone());
                                    b":1\r\n".to_vec()
                                } else {
                                    b":0\r\n".to_vec()
                                }
                            }
                            b"EXPIRE" => b":1\r\n".to_vec(),
                            _ => panic!("unexpected Home command: {:?}", args[0]),
                        }
                    };
                    if connection.stream.write_all(&response).await.is_err() {
                        return;
                    }
                }
            });
        }
        peers.abort_all();
        while peers.join_next().await.is_some() {}
    });
    (home, reject, stop, task)
}
#[tokio::test]
async fn home_is_exclusive_authority_for_instruction_and_reasoning_replay() {
    let (home, reject, stop, peer) = home_peer().await;
    let (base, _, upstream) = upstream().await;
    let one = provider(Some(home.clone()));
    let two = provider(Some(home));
    let local = provider(None);
    let auth = credential(&base);
    let caller = context("openai-response", "caller");
    prepare(
        &one,
        request(
            "openai-response",
            instruction("start", Some("home baseline")),
            Some("home-session"),
        ),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    let reused = prepare(
        &two,
        request(
            "openai-response",
            instruction("reuse", None),
            Some("home-session"),
        ),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    assert_eq!(baseline(&body(&reused)), "home baseline");
    assert_eq!(
        prepare(
            &local,
            request(
                "openai-response",
                instruction("reuse", None),
                Some("home-session")
            ),
            auth.clone(),
            caller.clone()
        )
        .await
        .unwrap_err()
        .status,
        StatusCode::CONFLICT
    );
    let (first, next) = claude_turns();
    let claude = context("claude", "caller");
    let prepared = prepare(
        &one,
        request("claude", first, Some("home-reasoning")),
        auth.clone(),
        claude.clone(),
    )
    .await
    .unwrap();
    complete(&one, prepared, auth.clone(), claude.clone()).await;
    assert_eq!(
        reasoning_count(&body(
            &prepare(
                &two,
                request("claude", next.clone(), Some("home-reasoning")),
                auth.clone(),
                claude.clone()
            )
            .await
            .unwrap()
        )),
        1
    );
    assert_eq!(
        reasoning_count(&body(
            &prepare(
                &local,
                request("claude", next.clone(), Some("home-reasoning")),
                auth.clone(),
                claude.clone()
            )
            .await
            .unwrap()
        )),
        0
    );
    reject.store(true, Ordering::SeqCst);
    let mut readonly = request("claude", next.clone(), Some("home-reasoning"));
    readonly.operation = "count_tokens".into();
    assert_eq!(
        reasoning_count(&body(
            &prepare(&two, readonly, auth.clone(), claude.clone())
                .await
                .unwrap()
        )),
        0
    );
    let mut compact = request(
        "openai-response",
        instruction("reuse", None),
        Some("home-session"),
    );
    compact.path = "/v1/responses/compact".into();
    assert!(
        body(
            &prepare(&two, compact, auth.clone(), caller.clone())
                .await
                .unwrap()
        )["client_metadata"]
            .get("cpa_session_instructions")
            .is_none()
    );
    assert_eq!(
        prepare(
            &two,
            request("claude", next, Some("home-reasoning")),
            auth.clone(),
            claude
        )
        .await
        .unwrap_err()
        .status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        prepare(
            &two,
            request(
                "openai-response",
                instruction("reuse", None),
                Some("home-session")
            ),
            auth,
            caller
        )
        .await
        .unwrap_err()
        .status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    stop.cancel();
    peer.await.unwrap();
    upstream.abort();
}

#[tokio::test]
async fn managed_websocket_reuse_requires_latest_proven_branch() {
    use axum::{
        extract::ws::{Message, WebSocketUpgrade},
        routing::get,
    };
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    let app = Router::new().route("/responses", get(move |upgrade: WebSocketUpgrade| {
        let captured = captured.clone();
        async move { upgrade.on_upgrade(move |mut socket| async move {
            for index in 1..=2 {
                let message = socket.recv().await.unwrap().unwrap();
                let request: Value = serde_json::from_slice(&message.into_data()).unwrap();
                let parent = request["previous_response_id"].as_str().unwrap_or("").to_owned();
                captured.lock().unwrap().push(request);
                for kind in ["response.created", "response.completed"] {
                    let event = json!({"type":kind,"response":{"id":format!("turn-{index}"),"previous_response_id":parent,"status":"completed","model":"gpt-5.4","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}});
                    socket.send(Message::Text(event.to_string().into())).await.unwrap();
                }
            }
            while let Some(Ok(_)) = socket.recv().await {}
        }) }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut auth = (*credential(&base)).clone();
    auth.attributes.insert("websockets".into(), "true".into());
    auth.proxy_url = "direct".into();
    let auth = Arc::new(auth);
    let mut caller = (*context("openai-response", "caller")).clone();
    caller.target_format = "codex-websocket".into();
    caller.execution_session_id = Some("instruction-websocket".into());
    let caller = Arc::new(caller);
    let provider = provider(None);
    for index in 1..=2 {
        let mut payload = if index == 1 {
            instruction("start", Some("socket baseline"))
        } else {
            instruction("reuse", None)
        };
        if index == 2 {
            payload["previous_response_id"] = json!("turn-1");
        }
        let prepared = prepare(
            &provider,
            request("openai-response", payload, Some("session")),
            auth.clone(),
            caller.clone(),
        )
        .await
        .unwrap();
        complete(&provider, prepared, auth.clone(), caller.clone()).await;
    }
    let mut branch = instruction("reuse", None);
    branch["previous_response_id"] = json!("turn-1");
    let prepared = prepare(
        &provider,
        request("openai-response", branch, Some("session")),
        auth.clone(),
        caller.clone(),
    )
    .await
    .unwrap();
    let error = match provider
        .execute(prepared, auth, caller, CancellationToken::new())
        .await
    {
        Ok(_) => panic!("old websocket branch was accepted"),
        Err(error) => error,
    };
    assert_eq!(error.status, StatusCode::CONFLICT);
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(baseline(&seen[0]), "socket baseline");
    assert_eq!(seen[1]["previous_response_id"], "turn-1");
    assert!(seen.iter().all(|body| {
        body["client_metadata"]
            .get("cpa_session_instructions")
            .is_none()
    }));
    provider.close_execution_session("instruction-websocket");
    server.abort();
}
