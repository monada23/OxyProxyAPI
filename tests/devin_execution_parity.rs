//! Consumer regressions for CPA's Devin pre-output retry and Connect trailer contracts.
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot, SelectionRequest,
        coordinator::Coordinator,
        usage_publication::{PublishFuture, UsagePublisher},
    },
    plugin::services::UsageRecord,
    providers::{ProviderExecutor, devin::DevinProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::{CooldownReason, Scheduler, SchedulerConfig, Strategy},
    transport::{Transport, TransportConfig},
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_util::sync::CancellationToken;

const MODEL: &str = "devin/swe-2";

fn frame(flag: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![flag];
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(payload);
    bytes
}

fn successful_frames() -> Vec<u8> {
    include_str!("fixtures/compat/devin/response.connect.hex")
        .trim()
        .as_bytes()
        .chunks_exact(2)
        .map(|hex| u8::from_str_radix(std::str::from_utf8(hex).unwrap(), 16).unwrap())
        .collect()
}

struct Upstream {
    base: String,
    calls: Arc<Mutex<Vec<String>>>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Upstream {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Upstream {
    async fn new(first_body: Vec<u8>, disconnect: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = calls.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut chunk = [0; 4096];
                loop {
                    let n = socket.read(&mut chunk).await.unwrap();
                    assert_ne!(n, 0);
                    request.extend_from_slice(&chunk[..n]);
                    if let Some(end) = request.windows(4).position(|v| v == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&request[..end]);
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                name.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap())
                            })
                            .unwrap_or(0);
                        if request.len() >= end + 4 + length {
                            break;
                        }
                    }
                }
                let headers = String::from_utf8_lossy(&request);
                let auth = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("authorization")
                            .then(|| value.trim().to_owned())
                    })
                    .unwrap();
                let first = auth == "Basic c1-c1";
                seen.lock().unwrap().push(auth);
                let body = if first {
                    first_body.clone()
                } else {
                    successful_frames()
                };
                let length = body.len() + usize::from(first && disconnect);
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/connect+proto\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n"
                );
                socket.write_all(head.as_bytes()).await.unwrap();
                socket.write_all(&body).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        Self {
            base,
            calls,
            server,
        }
    }
}

#[derive(Default)]
struct Published(Mutex<Vec<UsageRecord>>);
impl UsagePublisher for Published {
    fn publish<'a>(&'a self, record: UsageRecord, _cancel: CancellationToken) -> PublishFuture<'a> {
        Box::pin(async move { self.0.lock().unwrap().push(record) })
    }
}

fn coordinator(upstream: &Upstream, action: Option<&str>) -> (Coordinator, Arc<Published>) {
    let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
        strategy: Strategy::FillFirst,
        transient_error_cooldown: Some(Duration::from_secs(300)),
        ..Default::default()
    }));
    let registry = Arc::new(ModelRegistry::default());
    for (id, priority) in [("c1", 10), ("c2", 0)] {
        let mut credential = CredentialSnapshot {
            id: id.into(),
            provider: "devin".into(),
            status: "active".into(),
            models: Arc::from([Arc::from(MODEL)]),
            priority,
            capacity: 1,
            proxy_url: "direct".into(),
            ..Default::default()
        };
        credential
            .attributes
            .insert("session_token".into(), id.into());
        credential
            .attributes
            .insert("base_url".into(), upstream.base.clone());
        credential.metadata.insert(
            "quota_signals".into(),
            json!({
                "weekly_quota_reset_at": chrono::Utc::now().checked_add_signed(chrono::Duration::days(2)).unwrap().to_rfc3339()
            }),
        );
        if let Some(action) = action {
            credential.metadata.insert(
                "request_scoped_errors".into(),
                json!([{
                    "status": 502, "match": ["empty completion"], "action": action
                }]),
            );
        }
        registry.register(
            credential.id.clone(),
            credential.provider.clone(),
            Arc::from([Arc::new(ModelInfo {
                id: MODEL.into(),
                ..Default::default()
            })]),
        );
        scheduler.register(Arc::new(credential)).unwrap();
    }
    let coordinator = Coordinator::new(
        Arc::new(Config::parse_yaml(b"port: 0\n").unwrap()),
        scheduler,
        registry,
        Arc::new(RuntimeTasks::default()),
    );
    coordinator.register_executor(
        "devin".into(),
        Arc::new(ProviderExecutor::Devin(DevinProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
        ))),
    );
    let published = Arc::new(Published::default());
    coordinator.set_usage_publisher(Some(published.clone()));
    (coordinator, published)
}

fn request(stream: bool) -> ExecutionRequest {
    let payload = Bytes::from(
        json!({
            "model": MODEL, "input": [{"type":"user_input","content":[{"type":"text","text":"hi"}]}]
        })
        .to_string(),
    );
    ExecutionRequest {
        model: MODEL.into(),
        payload: payload.clone(),
        original_payload: payload,
        source_format: "interactions".into(),
        response_format: "interactions".into(),
        stream,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1beta/interactions".into(),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}

fn context() -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "devin-attempt".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: MODEL.into(),
        route: "/v1beta/interactions".into(),
        source_format: "interactions".into(),
        target_format: "interactions".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "fixture".into(),
        client_key_hash: None,
        request_capture: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
    })
}

fn available(coordinator: &Coordinator, id: &str) -> bool {
    coordinator
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "devin".into(),
                model: MODEL.into(),
                scope: ScopeSnapshot {
                    credentials: Some(Arc::new([Arc::from(id)].into_iter().collect())),
                    ..Default::default()
                },
                ..Default::default()
            },
            Instant::now(),
        )
        .is_ok()
}

#[tokio::test]
async fn http_200_quota_trailer_cools_and_only_pre_output_failure_fails_over() {
    for stream in [false, true] {
        for generated in [false, true] {
            // Usage alone does not accept generation when completion tokens are zero.
            let mut body = frame(0, &[0x3a, 2, 0x10, 100]);
            if generated {
                body.extend(frame(0, b"\x1a\x05hello"));
            }
            body.extend(frame(
                2,
                br#"{"error":{"code":"resource_exhausted","message":"weekly quota exhausted"}}"#,
            ));
            let upstream = Upstream::new(body, false).await;
            let (coordinator, published) = coordinator(&upstream, None);
            let result = coordinator
                .execute(request(stream), context(), CancellationToken::new())
                .await;
            if !generated {
                let response = result.unwrap();
                let bytes = response.body.collect().await.unwrap().to_bytes();
                assert!(String::from_utf8_lossy(&bytes).contains("hi"));
                assert_eq!(
                    *upstream.calls.lock().unwrap(),
                    ["Basic c1-c1", "Basic c2-c2"]
                );
            } else if stream {
                assert!(result.unwrap().body.collect().await.is_err());
            } else {
                let error = result.err().unwrap();
                assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
                assert!(error.accepted && !error.stream_truncated);
            }
            coordinator.tasks.join().await.unwrap();
            if generated {
                assert_eq!(*upstream.calls.lock().unwrap(), ["Basic c1-c1"]);
            }
            assert!(!available(&coordinator, "c1"));
            assert!(available(&coordinator, "c2"));
            let cooldowns = coordinator.scheduler.cooldowns(Instant::now());
            assert_eq!(cooldowns.len(), 1);
            assert_eq!(cooldowns[0].credential_id.as_ref(), "c1");
            assert_eq!(cooldowns[0].reason, CooldownReason::CredentialQuota);
            assert!(cooldowns[0].remaining > Duration::from_secs(3600));
            let records = published.0.lock().unwrap();
            let failed = records.iter().find(|record| record.failed).unwrap();
            assert_eq!(failed.detail["input_tokens"], 100);
        }
    }
}

#[tokio::test]
async fn empty_eos_and_pre_output_disconnect_rotate_without_cooling_healthy_credentials() {
    for stream in [false, true] {
        for (body, disconnect) in [
            (frame(2, b"{}"), false),
            (Vec::new(), false),
            (vec![0, 0], true),
        ] {
            let upstream = Upstream::new(body, disconnect).await;
            let (coordinator, published) = coordinator(&upstream, None);
            let response = coordinator
                .execute(request(stream), context(), CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(response.status, StatusCode::OK);
            response.body.collect().await.unwrap();
            coordinator.tasks.join().await.unwrap();
            assert_eq!(
                *upstream.calls.lock().unwrap(),
                ["Basic c1-c1", "Basic c2-c2"]
            );
            assert!(available(&coordinator, "c1") && available(&coordinator, "c2"));
            assert!(coordinator.scheduler.cooldowns(Instant::now()).is_empty());
            assert_eq!(
                published
                    .0
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|record| record.failed)
                    .count(),
                1
            );
        }
    }
}

#[tokio::test]
async fn post_output_disconnect_is_not_replayed_and_keeps_failed_usage() {
    for stream in [false, true] {
        let mut body = successful_frames();
        body.truncate(body.len() - 7); // Drop only the EOS trailer, retaining text and usage.
        let upstream = Upstream::new(body, true).await;
        let (coordinator, published) = coordinator(&upstream, None);
        let result = coordinator
            .execute(request(stream), context(), CancellationToken::new())
            .await;
        if stream {
            assert!(result.unwrap().body.collect().await.is_err());
        } else {
            let error = result.err().unwrap();
            assert!(error.accepted && error.stream_truncated);
        }
        coordinator.tasks.join().await.unwrap();
        assert_eq!(*upstream.calls.lock().unwrap(), ["Basic c1-c1"]);
        assert!(available(&coordinator, "c1") && available(&coordinator, "c2"));
        assert!(coordinator.scheduler.cooldowns(Instant::now()).is_empty());
        let records = published.0.lock().unwrap();
        assert_eq!(records.len(), 1);
        assert!(records[0].failed);
        assert_eq!(records[0].detail["output_tokens"], 20);
    }
}

#[tokio::test]
async fn configured_empty_completion_actions_override_builtin_no_cooldown_failover() {
    for stream in [false, true] {
        for action in [
            "stop",
            "continue",
            "stop-and-cooldown",
            "continue-and-cooldown",
        ] {
            let upstream = Upstream::new(frame(2, b"{}"), false).await;
            let (coordinator, _) = coordinator(&upstream, Some(action));
            let result = coordinator
                .execute(request(stream), context(), CancellationToken::new())
                .await;
            if action.starts_with("continue") {
                result.unwrap().body.collect().await.unwrap();
                assert_eq!(
                    *upstream.calls.lock().unwrap(),
                    ["Basic c1-c1", "Basic c2-c2"]
                );
            } else {
                assert_eq!(result.err().unwrap().status, StatusCode::BAD_GATEWAY);
                assert_eq!(*upstream.calls.lock().unwrap(), ["Basic c1-c1"]);
            }
            coordinator.tasks.join().await.unwrap();
            assert_eq!(available(&coordinator, "c1"), !action.ends_with("cooldown"));
            assert!(available(&coordinator, "c2"));
        }
    }
}
