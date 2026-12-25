use std::{collections::BTreeMap, io, sync::Arc, time::Duration};

use axum::{
    Router,
    body::Body,
    response::{IntoResponse, Response},
    routing::post,
};
use bytes::Bytes;
use futures_util::stream;
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot,
        coordinator::Coordinator, presentation::ResponsePresentation,
    },
    providers::{ProviderExecutor, openai::OpenAiCompatProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::{RetryConfig, Scheduler, SchedulerConfig, Strategy},
    transport::Transport,
};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

enum UpstreamCall {
    Blocked {
        authorization: String,
        release: oneshot::Sender<()>,
    },
    Stream(mpsc::Sender<Result<Bytes, io::Error>>),
}

fn request(mode: &str, stream: bool) -> ExecutionRequest {
    let payload = Bytes::from(
        serde_json::to_vec(&json!({
            "model": "public",
            "messages": [{"role":"user", "content":mode}],
            "stream": stream
        }))
        .unwrap(),
    );
    ExecutionRequest {
        model: "public".into(),
        original_payload: payload.clone(),
        payload,
        source_format: "openai".into(),
        response_format: "openai".into(),
        stream,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1/chat/completions".into(),
        headers: HeaderMap::new(),
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}

fn context() -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: Uuid::new_v4(),
        trace_id: "trace".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: "public".into(),
        route: "/v1/chat/completions".into(),
        source_format: "openai".into(),
        target_format: "openai".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "client".into(),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}

fn credential(id: &str, provider: &str, base_url: &str) -> CredentialSnapshot {
    let mut credential = CredentialSnapshot {
        id: Arc::from(id),
        provider: Arc::from(provider),
        status: "active".into(),
        models: Arc::from([Arc::from("public")]),
        capacity: 1,
        ..Default::default()
    };
    credential.attributes.insert("api_key".into(), id.into());
    credential
        .attributes
        .insert("base_url".into(), base_url.into());
    credential
        .metadata
        .insert("models".into(), json!([{"alias":"public","name":"public"}]));
    credential
}

fn coordinator(base_url: &str) -> Coordinator {
    let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
        strategy: Strategy::FillFirst,
        retry: RetryConfig {
            request_retry: 1,
            ..Default::default()
        },
        ..Default::default()
    }));
    let registry = Arc::new(ModelRegistry::default());
    for (id, provider) in [("c1", "p1"), ("c2", "p2")] {
        let credential = credential(id, provider, base_url);
        registry.register(
            credential.id.clone(),
            credential.provider.clone(),
            Arc::from([Arc::new(ModelInfo {
                id: "public".into(),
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
    let transport = Arc::new(Transport::new(Default::default()).unwrap());
    let catalogs = Arc::new(Catalogs::embedded().unwrap());
    for provider in ["p1", "p2"] {
        coordinator.register_executor(
            provider.into(),
            Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
                provider.into(),
                transport.clone(),
                None,
                Arc::new(json!({})),
                catalogs.clone(),
                None,
            ))),
        );
    }
    coordinator
}

fn success() -> Response {
    axum::Json(json!({
        "id":"chatcmpl-inflight",
        "object":"chat.completion",
        "model":"public",
        "choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}
    }))
    .into_response()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coordinator_snapshot_tracks_retry_provider_stream_eof_drop_and_error() {
    tokio::time::timeout(Duration::from_secs(8), async {
    let (calls, mut received) = mpsc::unbounded_channel();
    let router = Router::new().route(
        "/chat/completions",
        post(move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
            let calls = calls.clone();
            async move {
                let mode = body.pointer("/messages/0/content").and_then(Value::as_str).unwrap_or("");
                let authorization = headers
                    .get(http::header::AUTHORIZATION)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                match mode {
                    "retry" => {
                        let (release, wait) = oneshot::channel();
                        calls
                            .send(UpstreamCall::Blocked {
                                authorization: authorization.clone(),
                                release,
                            })
                            .unwrap();
                        let _ = wait.await;
                        if authorization.ends_with("c1") {
                            (StatusCode::BAD_GATEWAY, "first provider failed").into_response()
                        } else {
                            success()
                        }
                    }
                    "stream-eof" | "stream-drop" | "stream-cancel" => {
                        let (sender, receiver) = mpsc::channel(4);
                        calls.send(UpstreamCall::Stream(sender)).unwrap();
                        let body = Body::from_stream(stream::unfold(receiver, |mut receiver| async {
                            receiver.recv().await.map(|chunk| (chunk, receiver))
                        }));
                        Response::builder()
                            .header(http::header::CONTENT_TYPE, "text/event-stream")
                            .body(body)
                            .unwrap()
                    }
                    "error" => (StatusCode::BAD_GATEWAY, "upstream failed").into_response(),
                    _ => success(),
                }
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let coordinator = Arc::new(coordinator(&base_url));
    assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));

    let retry = tokio::spawn({
        let coordinator = coordinator.clone();
        async move {
            coordinator
                .execute(request("retry", false), context(), CancellationToken::new())
                .await
        }
    });
    let UpstreamCall::Blocked {
        authorization,
        release,
    } = received.recv().await.unwrap()
    else {
        panic!("expected first provider request")
    };
    assert_eq!(authorization, "Bearer c1");
    let (count, first_started, providers) = coordinator.in_flight_snapshot();
    assert_eq!(count, 1);
    assert!(first_started.is_some());
    assert_eq!(providers, BTreeMap::from([("p1".into(), 1)]));
    release.send(()).unwrap();
    let UpstreamCall::Blocked {
        authorization,
        release,
    } = received.recv().await.unwrap()
    else {
        panic!("expected retry provider request")
    };
    assert_eq!(authorization, "Bearer c2");
    let (count, started, providers) = coordinator.in_flight_snapshot();
    assert_eq!(count, 1);
    assert!(started.is_some());
    assert_eq!(
        started, first_started,
        "retry retains the logical request start"
    );
    assert_eq!(providers, BTreeMap::from([("p2".into(), 1)]));
    release.send(()).unwrap();
    let response = retry.await.unwrap().unwrap();
    coordinator.tasks.join().await.unwrap();
    assert_eq!(
        coordinator.in_flight_snapshot().0,
        1,
        "queued body is not delivered EOF"
    );
    response.body.collect().await.unwrap();
    coordinator.tasks.join().await.unwrap();
    assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));

    for (mode, presented) in [
        ("stream-eof", false),
        ("stream-eof", true),
        ("stream-drop", false),
        ("stream-drop", true),
        ("stream-cancel", true),
    ] {
        let cancel = CancellationToken::new();
        let request = tokio::spawn({
            let coordinator = coordinator.clone();
            let cancel = cancel.clone();
            async move {
                if presented {
                    coordinator
                        .execute_with_response_presentation(
                            request(mode, true),
                            context(),
                            cancel,
                            None,
                            ResponsePresentation {
                                interval: Duration::ZERO,
                                before_first_token: false,
                                heartbeat: Bytes::new(),
                                headers: HeaderMap::new(),
                                error_response: |error| oxyproxy_api::core::ExecutionResponse {
                                    status: error.status,
                                    headers: error.headers.clone(),
                                    body: Body::from(error.body.clone()),
                                    incomplete: false,
                                    metadata: BTreeMap::new(),
                                },
                                error_frame: |error| error.body.clone(),
                            },
                            None,
                        )
                        .await
                } else {
                    coordinator
                        .execute(request(mode, true), context(), cancel)
                        .await
                }
            }
        });
        let UpstreamCall::Stream(sender) = received.recv().await.unwrap() else {
            panic!("expected streamed provider response")
        };
        sender
            .send(Ok(Bytes::from_static(
                b"data: {\"id\":\"chunk\",\"object\":\"chat.completion.chunk\",\"model\":\"public\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n",
            )))
            .await
            .unwrap();
        let mut response = request.await.unwrap().unwrap();
        assert!(response.body.frame().await.unwrap().is_ok());
        assert_eq!(coordinator.in_flight_snapshot().0, 1);
        if mode == "stream-eof" {
            sender
                .send(Ok(Bytes::from_static(
                    b"data: {\"id\":\"chunk\",\"object\":\"chat.completion.chunk\",\"model\":\"public\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
                )))
                .await
                .unwrap();
            drop(sender);
            coordinator.tasks.join().await.unwrap();
            assert_eq!(coordinator.in_flight_snapshot().0, 1);
            response.body.collect().await.unwrap();
        } else if mode == "stream-cancel" {
            cancel.cancel();
            coordinator.tasks.join().await.unwrap();
            assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));
            drop(response);
            drop(sender);
        } else {
            drop(response);
            assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));
            drop(sender);
        }
        coordinator.tasks.join().await.unwrap();
        assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));
    }

    assert!(coordinator
        .execute(request("error", false), context(), CancellationToken::new())
        .await
        .is_err());
    coordinator.tasks.join().await.unwrap();
    assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));

    coordinator.set_config(Arc::new(
        Config::parse_yaml(b"home:\n  enabled: true\nport: 0\n").unwrap(),
    ));
    assert!(coordinator
        .execute(request("error", false), context(), CancellationToken::new())
        .await
        .is_err());
    assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));

    server.abort();
    let _ = tokio::time::timeout(Duration::from_secs(1), coordinator.tasks.join()).await;
    }).await.expect("logical in-flight lifecycle finishes within the fixture deadline");
}
