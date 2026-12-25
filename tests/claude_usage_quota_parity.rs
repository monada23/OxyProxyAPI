use axum::{Router, body::Body, routing::post};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use oxyproxy_api::{
    core::{
        AttemptOutcome, CredentialSnapshot, ExecutionError, ExecutionObservation, ExecutionRequest,
        RequestContext, SelectionRequest,
    },
    providers::claude::{ClaudeProvider, ClaudeState},
    registry::catalog::Catalogs,
    scheduler::{Scheduler, SchedulerConfig},
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "claude-parity".into(),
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
        caller_scope: "test-caller".into(),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}

struct Harness {
    provider: ClaudeProvider,
    credential: Arc<CredentialSnapshot>,
    server: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}

impl Harness {
    async fn new(status: StatusCode, headers: HeaderMap, body: Body, config: Value) -> Self {
        let body = Arc::new(Mutex::new(Some(body)));
        let router = Router::new().route(
            "/v1/messages",
            post(move || {
                let body = body.lock().unwrap().take().unwrap();
                let headers = headers.clone();
                async move { (status, headers, body) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let kv = Arc::new(
            oxyproxy_api::runtime::kv::BoltStore::open(&directory.path().join("kv.db")).unwrap(),
        );
        let provider = ClaudeProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            Arc::new(config),
            Arc::new(Catalogs::embedded().unwrap()),
            ClaudeState::Local(kv),
        );
        let credential = Arc::new(CredentialSnapshot {
            id: "claude-loopback".into(),
            provider: "claude".into(),
            status: "active".into(),
            models: vec![Arc::from("claude-test"), Arc::from("claude-other")].into(),
            attributes: BTreeMap::from([
                ("api_key".into(), "fixture-key".into()),
                ("base_url".into(), format!("http://{address}")),
            ]),
            ..Default::default()
        });
        Self {
            provider,
            credential,
            server,
            _directory: directory,
        }
    }

    async fn execute(
        &self,
        stream: bool,
        format: &str,
        observation: ExecutionObservation,
        cancel: CancellationToken,
    ) -> Result<oxyproxy_api::core::ExecutionResponse, ExecutionError> {
        let request = ExecutionRequest {
            model: "claude-test".into(),
            original_payload: Bytes::new(),
            payload: Bytes::from_static(br#"{"model":"claude-test","max_tokens":10,"messages":[{"role":"user","content":"hello"}]}"#),
            source_format: "claude".into(),
            response_format: format.into(),
            stream,
            operation: "generate".into(),
            method: Method::POST,
            path: "/v1/messages".into(),
            headers: HeaderMap::new(),
            query: vec![],
            metadata: BTreeMap::new(),
            proxy_override: None,
        };
        let mut prepared = self
            .provider
            .prepare(request, self.credential.clone(), context(), cancel.clone())
            .await
            .unwrap();
        prepared.observation = Some(observation);
        self.provider
            .execute(prepared, self.credential.clone(), context(), cancel)
            .await
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn event(value: Value) -> String {
    format!("data: {value}\n\n")
}

#[tokio::test]
async fn observed_usage_survives_drop_cancel_error_and_eof_without_terminal_success() {
    for ending in ["drop", "cancel", "eof", "transport-error", "upstream-error"] {
        let prefix = event(
            json!({"type":"message_start","message":{"id":"msg_partial","model":"claude-test","type":"message","role":"assistant","content":[],"usage":{"input_tokens":11,"cache_read_input_tokens":5,"cache_creation_input_tokens":3,"output_tokens":0}}}),
        ) + &event(
            json!({"type":"message_delta","delta":{},"usage":{"output_tokens":7}}),
        );
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let ending_owned = ending.to_owned();
        let body = Body::from_stream(
            stream::once(async move { Ok::<_, std::io::Error>(Bytes::from(prefix)) })
                .chain(stream::once(async move {
                    let _ = gate.await;
                    match ending_owned.as_str() {
                        "transport-error" => Err(std::io::Error::other("loopback body failure")),
                        "upstream-error" => Ok(Bytes::from(event(json!({"type":"error","error":{"type":"overloaded_error","message":"loopback overload"}})))),
                        _ => Ok(Bytes::new()),
                    }
                })),
        );
        let harness = Harness::new(StatusCode::OK, HeaderMap::new(), body, json!({})).await;
        let observation = ExecutionObservation::default();
        let cancel = CancellationToken::new();
        let response = harness
            .execute(true, "claude", observation.clone(), cancel.clone())
            .await
            .unwrap();
        let mut body = response.body.into_data_stream();
        // Pull through message_delta; the upstream remains gated, without message_stop.
        loop {
            let bytes = body.next().await.unwrap().unwrap();
            if String::from_utf8_lossy(&bytes).contains("message_delta") {
                break;
            }
        }
        if ending == "drop" {
            drop(body);
            drop(release);
        } else {
            if ending == "cancel" {
                cancel.cancel();
            }
            let _ = release.send(());
            let mut failed = false;
            while let Some(chunk) = body.next().await {
                if chunk.is_err() {
                    failed = true;
                    break;
                }
            }
            if ending != "cancel" {
                assert!(failed, "{ending} must not become success");
            }
            assert!(
                body.next().await.is_none(),
                "{ending}: body must remain closed"
            );
        }
        let observed = observation.take();
        assert!(observed.accepted, "{ending}");
        assert!(!observed.terminal, "{ending}");
        let usage = observed.primary_detail.unwrap();
        assert_eq!(usage["input_tokens"], 11, "{ending}");
        assert_eq!(usage["cache_read_tokens"], 5, "{ending}");
        assert_eq!(usage["cache_creation_tokens"], 3, "{ending}");
        assert_eq!(usage["output_tokens"], 7, "{ending}");
        assert_eq!(usage["total_tokens"], 26, "{ending}");
    }
}

#[tokio::test]
async fn translated_partial_stream_and_final_unterminated_usage_keep_observed_counters() {
    for final_newline in [false, true] {
        let mut wire = event(
            json!({"type":"message_start","message":{"id":"msg_partial","model":"claude-test","usage":{"input_tokens":11,"cache_read_input_tokens":5,"cache_creation_input_tokens":3}}}),
        );
        wire.push_str(&format!(
            "data: {}",
            json!({"type":"message_delta","delta":{},"usage":{"output_tokens":7}})
        ));
        if final_newline {
            wire.push_str("\n\n");
        }
        let harness = Harness::new(
            StatusCode::OK,
            HeaderMap::new(),
            Body::from(wire),
            json!({}),
        )
        .await;
        let observation = ExecutionObservation::default();
        let response = harness
            .execute(
                true,
                "openai",
                observation.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let mut body = response.body.into_data_stream();
        let mut failed = false;
        while let Some(chunk) = body.next().await {
            if chunk.is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed, "truncated translated stream must fail");
        let observed = observation.take();
        assert!(!observed.terminal);
        let usage = observed.primary_detail.unwrap();
        assert_eq!(usage["input_tokens"], 11);
        assert_eq!(usage["output_tokens"], 7);
        assert_eq!(usage["total_tokens"], 26);
    }
}

#[tokio::test]
async fn quota_headers_reach_credential_or_model_scheduler_layers() {
    for (name, shared, model_cooling, fields) in [
        (
            "five-hour",
            true,
            false,
            vec![("anthropic-ratelimit-unified-5h-status", " ReJeCtEd ")],
        ),
        (
            "seven-day",
            true,
            false,
            vec![("anthropic-ratelimit-unified-7d-status", "rejected")],
        ),
        (
            "unified",
            true,
            false,
            vec![("anthropic-ratelimit-unified-status", "rejected")],
        ),
        (
            "model-option",
            false,
            true,
            vec![("anthropic-ratelimit-unified-5h-status", "rejected")],
        ),
        (
            "overage-only",
            false,
            false,
            vec![
                ("anthropic-ratelimit-unified-status", "rejected"),
                ("anthropic-ratelimit-unified-5h-status", "allowed_warning"),
                ("anthropic-ratelimit-unified-7d-status", "allowed"),
                ("anthropic-ratelimit-unified-overage-status", "rejected"),
            ],
        ),
        (
            "fable-omitted-five-hour",
            false,
            false,
            vec![
                ("anthropic-ratelimit-unified-status", "rejected"),
                ("anthropic-ratelimit-unified-7d-status", "allowed"),
                ("anthropic-ratelimit-unified-7d_oi-status", "rejected"),
            ],
        ),
        (
            "overage-claim-without-windows",
            false,
            false,
            vec![
                ("anthropic-ratelimit-unified-status", "rejected"),
                (
                    "anthropic-ratelimit-unified-representative-claim",
                    "overage",
                ),
            ],
        ),
        (
            "exhausted-shared-utilization",
            true,
            false,
            vec![
                ("anthropic-ratelimit-unified-status", "rejected"),
                ("anthropic-ratelimit-unified-7d-status", "allowed"),
                ("anthropic-ratelimit-unified-5h-utilization", "1.0"),
                ("anthropic-ratelimit-unified-7d_oi-status", "rejected"),
            ],
        ),
        ("ordinary-model-quota", false, false, vec![]),
    ] {
        let mut headers = HeaderMap::new();
        for (key, value) in fields {
            headers.insert(key, HeaderValue::from_str(value).unwrap());
        }
        let harness = Harness::new(
            StatusCode::TOO_MANY_REQUESTS,
            headers,
            Body::from(r#"{"error":{"type":"rate_limit_error","message":"quota exhausted"}}"#),
            json!({"upstream":{"claude":{"model-level-cooling":model_cooling}}}),
        )
        .await;
        let error = match harness
            .execute(
                false,
                "claude",
                ExecutionObservation::default(),
                CancellationToken::new(),
            )
            .await
        {
            Ok(_) => panic!("{name}: expected rejection"),
            Err(error) => error,
        };
        assert_eq!(error.credential_scoped, shared, "{name}");
        assert!(
            !error.transient_rate_limit,
            "{name}: CPA model quota is not transient capacity"
        );
        assert!(!error.request_scoped, "{name}");
        let now = Instant::now();
        let scheduler = Scheduler::new(SchedulerConfig::default());
        scheduler.register(harness.credential.clone()).unwrap();
        let select = |model: &str| SelectionRequest {
            provider: "claude".into(),
            model: model.into(),
            ..Default::default()
        };
        let lease = scheduler.acquire(&select("claude-test"), now).unwrap();
        scheduler.complete_at(
            lease,
            AttemptOutcome {
                status: Some(error.status.as_u16()),
                credential_scoped: error.credential_scoped,
                request_scoped: error.request_scoped,
                transient_rate_limit: error.transient_rate_limit,
                retry_after: error.retry_after,
                response_headers: error.headers,
                ..Default::default()
            },
            now,
        );
        assert!(
            scheduler.acquire(&select("claude-test"), now).is_err(),
            "{name}"
        );
        assert_eq!(
            scheduler.acquire(&select("claude-other"), now).is_err(),
            shared,
            "{name}"
        );
        assert!(
            scheduler
                .acquire(&select("claude-test"), now + Duration::from_secs(7200))
                .is_ok(),
            "{name}: fake-time recovery"
        );
    }
}

#[tokio::test]
async fn reset_hints_choose_latest_rejected_window_and_ignore_overage_billing_boundary() {
    let now = chrono::Utc::now();
    let mut headers = HeaderMap::new();
    for (key, value) in [
        (
            "anthropic-ratelimit-unified-5h-status",
            "rejected".to_owned(),
        ),
        (
            "anthropic-ratelimit-unified-7d-status",
            "rejected".to_owned(),
        ),
        (
            "anthropic-ratelimit-unified-5h-reset",
            (now + chrono::TimeDelta::seconds(120))
                .timestamp()
                .to_string(),
        ),
        (
            "anthropic-ratelimit-unified-7d-reset",
            (now + chrono::TimeDelta::seconds(600)).to_rfc3339(),
        ),
        ("retry-after", "2.5".to_owned()),
    ] {
        headers.insert(key, HeaderValue::from_str(&value).unwrap());
    }
    let harness = Harness::new(
        StatusCode::TOO_MANY_REQUESTS,
        headers,
        Body::from("quota exhausted"),
        json!({}),
    )
    .await;
    let error = match harness
        .execute(
            false,
            "claude",
            ExecutionObservation::default(),
            CancellationToken::new(),
        )
        .await
    {
        Ok(_) => panic!("expected rejection"),
        Err(error) => error,
    };
    let retry = error.retry_after.unwrap();
    assert!(
        retry > Duration::from_secs(590) && retry <= Duration::from_secs(630),
        "{retry:?}"
    );
    assert!(error.credential_scoped);

    let boundary = (now + chrono::TimeDelta::days(20)).timestamp().to_string();
    let mut headers = HeaderMap::new();
    for (key, value) in [
        ("anthropic-ratelimit-unified-status", "rejected"),
        ("anthropic-ratelimit-unified-5h-status", "allowed"),
        ("anthropic-ratelimit-unified-7d-status", "allowed"),
        ("anthropic-ratelimit-unified-overage-status", "rejected"),
        (
            "anthropic-ratelimit-unified-representative-claim",
            "overage",
        ),
        ("anthropic-ratelimit-unified-reset", boundary.as_str()),
        (
            "anthropic-ratelimit-unified-overage-reset",
            boundary.as_str(),
        ),
        ("retry-after", "5"),
    ] {
        headers.insert(key, HeaderValue::from_str(value).unwrap());
    }
    let harness = Harness::new(
        StatusCode::TOO_MANY_REQUESTS,
        headers,
        Body::from("quota exhausted"),
        json!({}),
    )
    .await;
    let error = match harness
        .execute(
            false,
            "claude",
            ExecutionObservation::default(),
            CancellationToken::new(),
        )
        .await
    {
        Ok(_) => panic!("expected rejection"),
        Err(error) => error,
    };
    assert!(!error.credential_scoped);
    assert_eq!(error.retry_after, None);
}
