use super::*;
use crate::{
    providers::codex::CodexProvider,
    registry::{ModelInfo, catalog::Catalogs},
    scheduler::{Scheduler, SchedulerConfig},
    transport::Transport,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn terminal_delivery_retains_logical_execution_until_delivery_or_drop() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
        scheduler.register(Arc::new(CredentialSnapshot {
            id: "delivery".into(), provider: "codex".into(), status: "active".into(), capacity: 1,
            models: vec![Arc::from("gpt-live-1-codex")].into(), metadata: BTreeMap::from([("access_token".into(), json!("local-oauth"))]), ..Default::default()
        })).unwrap();
        let registry = Arc::new(ModelRegistry::default());
        registry.register("delivery".into(), "codex".into(), vec![Arc::new(ModelInfo { id: "gpt-live-1-codex".into(), ..Default::default() })].into());
        let coordinator = Coordinator::new(Arc::new(Config::parse_yaml(b"port: 0\n").unwrap()), scheduler, registry, Arc::new(crate::runtime::RuntimeTasks::default()));
        coordinator.register_executor("codex".into(), Arc::new(ProviderExecutor::Codex(CodexProvider::new(Arc::new(Transport::new(Default::default()).unwrap()), None, None, Arc::new(json!({})), Arc::new(Catalogs::embedded().unwrap()), None))));
        let context = Arc::new(RequestContext {
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_id: Uuid::new_v4(), trace_id: "delivery".into(), access: Default::default(), client_metadata: Default::default(), scope: Default::default(), requested_model: "gpt-live-1-codex".into(), route: "/v1/realtime".into(), source_format: "realtime".into(), target_format: "codex".into(), session_id: None, parent_session_id: None, execution_session_id: None, translation_hooks: None, caller_scope: "delivery".into(), client_key_hash: None, request_capture: None,
        });
        let request = ExecutionRequest {
            model: context.requested_model.clone(), payload: Bytes::new(), original_payload: Bytes::new(), source_format: "realtime".into(), response_format: "codex".into(), stream: true, operation: "realtime".into(), method: http::Method::GET, path: context.route.clone(), headers: HeaderMap::new(), query: vec![], metadata: BTreeMap::new(), proxy_override: None,
        };
        let session = coordinator.open_realtime(request, context.clone(), coordinator.execution_authority(None).unwrap(), CancellationToken::new()).await.unwrap();
        assert_eq!(coordinator.in_flight_snapshot().0, 0, "an idle connection is not an active execution");
        for outcome in ["delivered", "failed", "cancelled"] {
            session.before_input(br#"{"type":"response.create"}"#, &context).await.unwrap();
            assert_eq!(coordinator.in_flight_snapshot().0, 1);
            let terminal = json!({"type":"response.done","response":{"id":outcome,"usage":{"input_tokens":120,"input_tokens_details":{"cached_tokens":20},"output_tokens":40,"total_tokens":160}}}).to_string();
            let delivery = session.observe_output(terminal.as_bytes()).await.unwrap().unwrap();
            assert_eq!(coordinator.in_flight_snapshot().0, 1, "settlement must not hide a terminal frame awaiting delivery");
            assert!(session.observe_output(terminal.as_bytes()).await.unwrap().is_none(), "a repeated terminal must not create another execution");
            let (mut writable, mut readable) = tokio::io::duplex(1);
            let (blocked, blocked_rx) = oneshot::channel();
            let sending = tokio::spawn(async move {
                let _delivery = delivery;
                writable.write_all(&terminal.as_bytes()[..1]).await.unwrap();
                blocked.send(()).unwrap();
                writable.write_all(&terminal.as_bytes()[1..]).await
            });
            blocked_rx.await.unwrap();
            assert_eq!(coordinator.in_flight_snapshot().0, 1, "actual downstream backpressure must retain logical observation");
            match outcome {
                "delivered" => { let mut frame = Vec::new(); readable.read_to_end(&mut frame).await.unwrap(); assert_eq!(serde_json::from_slice::<Value>(&frame).unwrap()["response"]["id"], outcome); assert!(sending.await.unwrap().is_ok()); }
                "failed" => { drop(readable); assert!(sending.await.unwrap().is_err()); }
                _ => { sending.abort(); assert!(sending.await.unwrap_err().is_cancelled()); }
            }
            assert_eq!(coordinator.in_flight_snapshot().0, 0);
        }
        session.close().await;
        coordinator.tasks.shutdown().await.unwrap();
    }).await.unwrap();
}
