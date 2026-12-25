use std::{
    collections::BTreeMap,
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use axum::{Router, body::Body, routing::post};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, Method};
use http_body_util::BodyExt;
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionRequest, ExecutionResponse, RequestContext, SelectionRequest,
        execution::ExecutionTask,
    },
    providers::{
        ProviderExecutor,
        claude::{ClaudeProvider, ClaudeState},
    },
    registry::catalog::Catalogs,
    runtime::{RuntimeTasks, kv::BoltStore},
    scheduler::Scheduler,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct Fixture {
    _directory: tempfile::TempDir,
    scheduler: Arc<Scheduler>,
    provider: Arc<ProviderExecutor>,
    server: tokio::task::JoinHandle<()>,
}
impl Fixture {
    async fn new(router: Router) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let directory = tempfile::tempdir().unwrap();
        let scheduler = Arc::new(Scheduler::default());
        let credential = CredentialSnapshot {
            id: "fixture".into(),
            provider: "claude".into(),
            status: "active".into(),
            capacity: 1,
            models: Arc::from([Arc::from("claude-test")]),
            attributes: BTreeMap::from([
                ("api_key".into(), "fixture-secret".into()),
                ("base_url".into(), format!("http://{address}")),
            ]),
            ..Default::default()
        };
        scheduler.register(Arc::new(credential)).unwrap();
        let kv = Arc::new(BoltStore::open(&directory.path().join("kv.db")).unwrap());
        let provider = Arc::new(ProviderExecutor::Claude(ClaudeProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            ClaudeState::Local(kv),
        )));
        Self {
            _directory: directory,
            scheduler,
            provider,
            server,
        }
    }

    async fn execute(&self, stream: bool, tasks: &RuntimeTasks) -> ExecutionResponse {
        let context = Arc::new(RequestContext {
            request_id: Uuid::new_v4(),
            trace_id: "fixture-trace".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: Default::default(),
            requested_model: "claude-test".into(),
            route: "/v1/messages".into(),
            source_format: "claude".into(),
            target_format: "claude".into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
            caller_scope: Arc::from(""),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
        });
        let lease = self
            .scheduler
            .acquire(
                &SelectionRequest {
                    provider: "claude".into(),
                    model: "claude-test".into(),
                    scope: context.scope.clone(),
                    ..Default::default()
                },
                Instant::now(),
            )
            .unwrap();
        let payload = Bytes::from(json!({"model":"claude-test","stream":stream,"max_tokens":100,"messages":[{"role":"user","content":"hello"}]}).to_string());
        let request = ExecutionRequest {
            model: "claude-test".into(),
            original_payload: payload.clone(),
            payload,
            source_format: "claude".into(),
            response_format: "claude".into(),
            stream,
            operation: "generate".into(),
            method: Method::POST,
            path: "/v1/messages".into(),
            headers: HeaderMap::new(),
            query: vec![],
            metadata: BTreeMap::new(),
            proxy_override: None,
        };
        let cancel = CancellationToken::new();
        let mut prepared = self
            .provider
            .prepare(
                request,
                lease.credential.clone(),
                context.clone(),
                cancel.clone(),
            )
            .await
            .unwrap();
        let task = ExecutionTask::start(self.scheduler.clone(), lease, context, &mut prepared)
            .await
            .unwrap();
        task.execute(self.provider.clone(), prepared, tasks, cancel)
            .await
            .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

#[tokio::test]
async fn real_forwarding_completes_and_releases_capacity() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let router = Router::new().route("/v1/messages", post(move |headers: HeaderMap| {
        let seen = seen.clone();
        async move {
            assert_eq!(headers["authorization"], "Bearer fixture-secret");
            seen.fetch_add(1, Ordering::SeqCst);
            axum::Json(json!({"id":"msg_fixture","type":"message","role":"assistant","model":"claude-test","content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn","usage":{"input_tokens":100,"cache_read_input_tokens":20,"output_tokens":40}}))
        }
    }));
    let fixture = Fixture::new(router).await;
    let tasks = RuntimeTasks::default();
    for _ in 0..2 {
        let response = fixture.execute(false, &tasks).await;
        let body: Value =
            serde_json::from_slice(&response.body.collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["content"][0]["text"], "hello");
    }
    tasks.shutdown().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn dropped_running_stream_cancels_and_releases_capacity_after_task_drain() {
    let router = Router::new().route("/v1/messages", post(|| async {
        let event = json!({"type":"message_start","message":{"id":"msg_running","type":"message","role":"assistant","model":"claude-test","content":[],"usage":{"input_tokens":100,"output_tokens":0}}});
        let first = stream::iter([Ok::<_, io::Error>(Bytes::from(format!("event: message_start\ndata: {event}\n\n")))]);
        Body::from_stream(first.chain(stream::pending()))
    }));
    let fixture = Fixture::new(router).await;
    let tasks = RuntimeTasks::default();
    let mut response = fixture.execute(true, &tasks).await;
    let first = response
        .body
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert!(String::from_utf8_lossy(&first).contains("message_start"));
    drop(response);
    tasks.shutdown().await.unwrap();
    let lease = fixture
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "claude".into(),
                model: "claude-test".into(),
                ..Default::default()
            },
            Instant::now(),
        )
        .unwrap();
    drop(lease);
}
