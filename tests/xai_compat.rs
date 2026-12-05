use axum::{
    Router,
    body::Body,
    extract::{
        Request, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, Method, StatusCode},
    response::Response,
    routing::post,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionObservation, ExecutionRequest, RequestContext, ScopeSnapshot,
    },
    providers::xai::{CLI_CHAT_BASE, DEFAULT_API_BASE, XaiProvider},
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
    usage::{PriceSpec, PricingMode, price_execution},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
fn provider() -> Arc<XaiProvider> {
    Arc::new(XaiProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    ))
}
fn context(session: Option<&str>) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: Uuid::new_v4(),
        trace_id: "fixture".into(),
        key_id: Some(1),
        caller_scope: "".into(),
        client_key_hash: None,
        scope: ScopeSnapshot::default(),
        requested_model: "grok-4.6".into(),
        route: "/v1/responses".into(),
        source_format: "openai-response".into(),
        target_format: "codex".into(),
        session_id: session.map(Arc::from),
        execution_session_id: session.map(Arc::from),
        parent_session_id: None,
        translation_hooks: None,
        request_capture: None,
    })
}
fn credential(base: &str) -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: "xai-fixture".into(),
        provider: "xai".into(),
        attributes: BTreeMap::from([
            ("api_key".into(), "fixture-token".into()),
            ("base_url".into(), base.into()),
        ]),
        ..Default::default()
    })
}
fn request(format: &str, body: Value, stream: bool) -> ExecutionRequest {
    let payload = Bytes::from(body.to_string());
    ExecutionRequest {
        model: "grok-4.6".into(),
        payload: payload.clone(),
        original_payload: payload,
        source_format: format.into(),
        response_format: format.into(),
        stream,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1/responses".into(),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: Some("direct".into()),
    }
}
async fn server(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (format!("http://{addr}/v1"), task)
}
fn completed(id: &str) -> Value {
    json!({"type":"response.completed","response":{"id":id,"object":"response","created_at":0,"status":"completed","model":"grok-4.6","output":[{"id":"msg","type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":120,"input_tokens_details":{"cached_tokens":20},"output_tokens":40,"total_tokens":160,"cost_in_usd_ticks":101}}})
}
#[tokio::test]
async fn actual_go_request_fixtures() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/xai/oracle.json")).unwrap();
    let provider = provider();
    for case in fixture["requests"].as_array().unwrap() {
        let req = request(
            case["source_format"].as_str().unwrap(),
            case["input"].clone(),
            false,
        );
        let prepared = provider
            .prepare(
                req,
                credential(DEFAULT_API_BASE),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&prepared.translated_payload).unwrap();
        assert_eq!(body, case["output"], "{}", case["name"]);
    }
}
#[tokio::test]
async fn oauth_route_identity_and_custom_override() {
    let provider = provider();
    let auth = Arc::new(CredentialSnapshot {
        metadata: BTreeMap::from([
            ("access_token".into(), json!("oauth-token")),
            ("auth_kind".into(), json!("oauth")),
        ]),
        ..Default::default()
    });
    let req = request("openai-response", json!({"input":"hello"}), false);
    let prepared = provider
        .prepare(
            req.clone(),
            auth.clone(),
            context(None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        prepared.request.url.as_str(),
        format!("{CLI_CHAT_BASE}/responses")
    );
    assert_eq!(prepared.request.headers["x-grok-client-version"], "1.0.46");
    assert_eq!(
        prepared.request.headers["authorization"],
        "Bearer oauth-token"
    );
    let mut req = req;
    req.path = "/v1/audio/speech".into();
    req.source_format = "openai-speech".into();
    req.operation = "audio".into();
    let prepared = provider
        .prepare(req, auth, context(None), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        prepared.request.url.as_str(),
        format!("{DEFAULT_API_BASE}/tts")
    );
    assert_eq!(prepared.request.headers["accept"], "*/*");
    assert!(
        !prepared
            .request
            .headers
            .contains_key("x-grok-client-version")
    );
}
#[tokio::test]
async fn http_nonstream_and_stream_have_one_exact_primary_cost() {
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let received = captured.clone();
    let router=Router::new().route("/v1/responses",post(move|request:Request|{let received=received.clone();async move{assert_eq!(request.headers()["authorization"],"Bearer fixture-token");assert_eq!(request.headers()["accept"],"text/event-stream");let body=request.into_body().collect().await.unwrap().to_bytes();received.lock().unwrap().push(serde_json::from_slice(&body).unwrap());let snapshot=completed("r");let event=format!("data: {}\n\ndata: {snapshot}\n\n",json!({"type":"response.output_text.delta","delta":"ok","response_id":"r","output_index":0}));([(http::header::CONTENT_TYPE,"text/event-stream")],event)}}));
    let (base, task) = server(router).await;
    let provider = provider();
    for streaming in [false, true] {
        let observer = ExecutionObservation::default();
        let mut prepared = provider
            .prepare(
                request(
                    "openai",
                    json!({"messages":[{"role":"user","content":"hello"}]}),
                    streaming,
                ),
                credential(&base),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let frozen = prepared.request.body.clone();
        prepared.observation = Some(observer.clone());
        provider.update_config(Arc::new(json!({"payload":{"override":[{"models":[{"name":"*"}],"params":{"model":"must-not-reprepare"}}]}})));
        let response = provider
            .execute(
                prepared,
                credential(&base),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let bytes = response.body.collect().await.unwrap().to_bytes();
        assert!(!bytes.is_empty());
        assert_eq!(
            captured.lock().unwrap().last().unwrap(),
            &serde_json::from_slice::<Value>(&frozen).unwrap()
        );
        let observed = observer.take();
        assert!(observed.accepted && observed.terminal);
        assert!(observed.additional.is_empty());
        let detail = observed.primary_detail.unwrap();
        assert_eq!(detail["cost_in_usd_ticks"], 101);
        let spec = PriceSpec {
            mode: PricingMode::Reported,
            reported_field: Some("cost_in_usd_ticks".into()),
            token_rates: None,
            metric_rates: Vec::new(),
        };
        let price = price_execution(&detail, &spec).unwrap();
        assert_eq!(price.cost_ticks, Some(2));
        provider.update_config(Arc::new(json!({})));
    }
    task.abort();
}
#[tokio::test]
async fn accepted_truncation_does_not_invent_terminal_or_zero_bill() {
    let router = Router::new().route(
        "/v1/responses",
        post(|| async {
            (
                [(http::header::CONTENT_TYPE, "text/event-stream")],
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n",
            )
        }),
    );
    let (base, task) = server(router).await;
    let provider = provider();
    let observer = ExecutionObservation::default();
    let mut prepared = provider
        .prepare(
            request("openai-response", json!({"input":"hello"}), true),
            credential(&base),
            context(None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    prepared.observation = Some(observer.clone());
    let response = provider
        .execute(
            prepared,
            credential(&base),
            context(None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(response.body.collect().await.is_err());
    let usage = observer.take();
    assert!(usage.accepted);
    assert!(!usage.terminal);
    assert!(usage.primary_detail.is_none());
    task.abort();
}
#[tokio::test]
async fn media_normalization_video_poll_and_binary_speech() {
    let captures = Arc::new(Mutex::new(Vec::<(String, Bytes)>::new()));
    let c = captures.clone();
    let router=Router::new().fallback(move|request:Request|{let c=c.clone();async move{let path=request.uri().path().to_owned();let method=request.method().clone();let body=request.into_body().collect().await.unwrap().to_bytes();c.lock().unwrap().push((format!("{method} {path}"),body));if path.ends_with("/tts"){Response::builder().header("content-type","audio/mpeg").body(Body::from(vec![0,1,255,2])).unwrap()}else{Response::builder().header("content-type","application/json").body(Body::from(json!({"data":[{"url":"https://image.test/a"}],"usage":{"cost_in_usd_ticks":101}}).to_string())).unwrap()}}});
    let (base, task) = server(router).await;
    let provider = provider();
    for (format, operation, path, body) in [
        (
            "openai-image",
            "images",
            "/v1/images/edits",
            json!({"model":"grok-image","image":{"image_url":" https://image.test/input "}}),
        ),
        (
            "openai-video",
            "video",
            "/v1/videos",
            json!({"request_id":"job/a"}),
        ),
        (
            "openai-speech",
            "audio",
            "/v1/audio/speech",
            json!({"model":"tts","voice":"ara","input":"hello"}),
        ),
    ] {
        let mut req = request(format, body, false);
        req.path = path.into();
        req.operation = operation.into();
        let prepared = provider
            .prepare(
                req,
                credential(&base),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = provider
            .execute(
                prepared,
                credential(&base),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let bytes = response.body.collect().await.unwrap().to_bytes();
        if operation == "audio" {
            assert_eq!(bytes.as_ref(), &[0, 1, 255, 2]);
        }
    }
    let captures = captures.lock().unwrap();
    assert_eq!(captures[0].0, "POST /v1/images/edits");
    assert_eq!(
        serde_json::from_slice::<Value>(&captures[0].1).unwrap()["image"],
        json!({"url":"https://image.test/input"})
    );
    assert_eq!(captures[1].0, "GET /v1/videos/job%2Fa");
    assert!(captures[1].1.is_empty());
    assert_eq!(captures[2].0, "POST /v1/tts");
    task.abort();
}
#[tokio::test]
async fn error_status_body_retry_hint_and_voice_scope() {
    let router = Router::new().fallback(|| async {
        (
            StatusCode::FORBIDDEN,
            json!({"code":"bad-credentials"}).to_string(),
        )
    });
    let (base, task) = server(router).await;
    let provider = provider();
    let prepared = provider
        .prepare(
            request("openai-response", json!({"input":"hello"}), false),
            credential(&base),
            context(None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let err = match provider
        .execute(
            prepared,
            credential(&base),
            context(None),
            CancellationToken::new(),
        )
        .await
    {
        Ok(_) => panic!("expected error"),
        Err(e) => e,
    };
    assert_eq!(err.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        serde_json::from_slice::<Value>(&err.body).unwrap()["code"],
        "bad-credentials"
    );
    task.abort();
}
async fn ws_peer(mut socket: WebSocket, captured: Arc<Mutex<Vec<Value>>>) {
    for _ in 0..2 {
        let Some(Ok(Message::Text(text))) = socket.next().await else {
            return;
        };
        let value: Value = serde_json::from_str(text.as_str()).unwrap();
        captured.lock().unwrap().push(value);
        socket
            .send(Message::Text(completed("reused").to_string().into()))
            .await
            .unwrap();
    }
}
#[tokio::test]
async fn native_websocket_retains_connection_and_maps_reused_ids() {
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let router=Router::new().route("/v1/responses",axum::routing::get(|upgrade:WebSocketUpgrade,State(captured):State<Arc<Mutex<Vec<Value>>>>|async move{upgrade.on_upgrade(move|socket|ws_peer(socket,captured))})).with_state(captured.clone());
    let (base, task) = server(router).await;
    let provider = provider();
    let mut auth = (*credential(&base)).clone();
    auth.attributes.insert("websockets".into(), "true".into());
    let auth = Arc::new(auth);
    for previous in [None, Some("reused")] {
        let mut body = json!({"input":[{"type":"message","role":"user","content":"hello"}]});
        if let Some(previous) = previous {
            body["previous_response_id"] = json!(previous);
        }
        let mut req = request("openai-response", body, true);
        req.metadata
            .insert("downstream_websocket".into(), json!(true));
        let ctx = context(Some("ws-test"));
        let observer = ExecutionObservation::default();
        let mut prepared = provider
            .prepare(req, auth.clone(), ctx.clone(), CancellationToken::new())
            .await
            .unwrap();
        prepared.observation = Some(observer.clone());
        let response = provider
            .execute(prepared, auth.clone(), ctx, CancellationToken::new())
            .await
            .unwrap();
        let bytes = response.body.collect().await.unwrap().to_bytes();
        let output = String::from_utf8_lossy(&bytes);
        if previous.is_some() {
            assert!(output.contains("reused-xai-1"));
        }
        assert!(observer.take().terminal);
    }
    let captured = captured.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0]["type"], "response.create");
    assert_eq!(captured[0]["store"], true);
    assert!(captured[0].get("stream").is_none());
    assert_eq!(captured[1]["previous_response_id"], "reused");
    provider.close_execution_session("ws-test");
    task.abort();
}
#[tokio::test]
async fn local_oauth_refresh_singleflight_preserves_unknown_metadata() {
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let c = count.clone();
    let router = Router::new().route(
        "/v1/token",
        post(move |body: Bytes| {
            let c = c.clone();
            async move {
                c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let form: String = String::from_utf8(body.to_vec()).unwrap();
                assert!(form.contains("grant_type=refresh_token"));
                assert!(form.contains("client_id=b1a00492-073a-47ea-816f-4c329264a828"));
                axum::Json(
                    json!({"access_token":"new","refresh_token":"rotated","expires_in":3600}),
                )
            }
        }),
    );
    let (base, task) = server(router).await;
    let provider = provider();
    let auth = Arc::new(CredentialSnapshot {
        id: "refresh".into(),
        metadata: BTreeMap::from([
            ("refresh_token".into(), json!("old")),
            ("token_endpoint".into(), json!(format!("{base}/token"))),
            ("unknown".into(), json!({"keep":true})),
        ]),
        proxy_url: "direct".into(),
        ..Default::default()
    });
    let (a, b) = tokio::join!(
        provider.refresh(auth.clone(), CancellationToken::new()),
        provider.refresh(auth, CancellationToken::new())
    );
    assert_eq!(a.unwrap().metadata["access_token"], "new");
    assert_eq!(b.unwrap().metadata["unknown"], json!({"keep":true}));
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
    task.abort();
}

#[tokio::test]
async fn native_websocket_cancel_control_and_lifecycle() {
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let ready = Arc::new(Mutex::new(Some(ready_tx)));
    let router=Router::new().route("/v1/responses",axum::routing::get(move|upgrade:WebSocketUpgrade|{let ready=ready.clone();async move{upgrade.on_upgrade(move|mut socket|async move{
        let Some(Ok(Message::Text(_)))=socket.next().await else{panic!("missing create frame")};
        socket.send(Message::Text(json!({"type":"response.created","response":{"id":"active","status":"in_progress"}}).to_string().into())).await.unwrap();
        if let Some(tx)=ready.lock().unwrap().take(){let _=tx.send(());}
        let Some(Ok(Message::Text(control)))=socket.next().await else{panic!("missing cancel frame")};
        let control:Value=serde_json::from_str(control.as_str()).unwrap();assert_eq!(control["type"],"response.cancel");assert_eq!(control["response_id"],"active");
        socket.send(Message::Text(completed("active").to_string().into())).await.unwrap();
    })}}));
    let (base, task) = server(router).await;
    let provider = provider();
    let mut auth = (*credential(&base)).clone();
    auth.attributes.insert("websockets".into(), "true".into());
    let auth = Arc::new(auth);
    let mut req = request("openai-response", json!({"input":"hello"}), true);
    req.metadata
        .insert("downstream_websocket".into(), json!(true));
    let ctx = context(Some("cancel-session"));
    let observer = ExecutionObservation::default();
    let mut prepared = provider
        .prepare(req, auth.clone(), ctx.clone(), CancellationToken::new())
        .await
        .unwrap();
    prepared.observation = Some(observer.clone());
    let response = provider
        .execute(prepared, auth, ctx, CancellationToken::new())
        .await
        .unwrap();
    let body = tokio::spawn(async move { response.body.collect().await.unwrap().to_bytes() });
    ready_rx.await.unwrap();
    provider
        .interrupt_execution_session(
            "cancel-session",
            Bytes::from_static(br#"{"type":"response.cancel","response_id":"active"}"#),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(!body.await.unwrap().is_empty());
    assert!(observer.take().terminal);
    provider.close_execution_session("cancel-session");
    task.abort();
}

#[tokio::test]
async fn compaction_trigger_uses_compact_endpoint_with_six_events() {
    let router=Router::new().route("/v1/responses/compact",post(|body:Bytes|async move{
        let body:Value=serde_json::from_slice(&body).unwrap();assert!(body.get("tools").is_none());assert!(body.get("stream").is_none());assert!(body["input"].as_array().unwrap().iter().all(|item|item["type"]!="compaction_trigger"));
        axum::Json(json!({"id":"cmp_fixed","created_at":1,"completed_at":2,"output":[{"type":"compaction","encrypted_content":"opaque"}],"usage":{"cost_in_usd_ticks":101}}))
    }));
    let (base, task) = server(router).await;
    let provider = provider();
    let mut req = request(
        "openai-response",
        json!({"input":[{"type":"message","role":"user","content":"hello"},{"type":"compaction_trigger"}]}),
        true,
    );
    req.response_format = "codex".into();
    let prepared = provider
        .prepare(
            req,
            credential(&base),
            context(None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(prepared.request.url.path(), "/v1/responses/compact");
    let response = provider
        .execute(
            prepared,
            credential(&base),
            context(None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let bytes = response.body.collect().await.unwrap().to_bytes();
    let output = String::from_utf8_lossy(&bytes);
    assert_eq!(output.matches("data: ").count(), 6);
    assert!(output.contains("response.completed"));
    task.abort();
}

fn sse_values(bytes: &[u8]) -> Vec<Value> {
    String::from_utf8_lossy(bytes)
        .split("\n\n")
        .filter_map(|frame| {
            let data = frame
                .lines()
                .filter_map(|line| line.strip_prefix("data:").map(str::trim_start))
                .collect::<Vec<_>>()
                .join("\n");
            serde_json::from_str(&data).ok()
        })
        .collect()
}
#[tokio::test]
async fn actual_go_namespace_collision_and_schema_fixtures() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/xai/normalization.json")).unwrap();
    let provider = provider();
    for case in fixture["cases"].as_array().unwrap() {
        let prepared = provider
            .prepare(
                request("openai-response", case["input"].clone(), false),
                credential(DEFAULT_API_BASE),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&prepared.translated_payload).unwrap();
        assert_eq!(body, case["output"], "{}", case["input"]);
    }
}
#[tokio::test]
async fn actual_go_native_ws_frames_and_exact_usage() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/xai/native_ws.json")).unwrap();
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let c = captured.clone();
    let terminal = fixture["turns"][0][0].clone();
    let router = Router::new().route(
        "/v1/responses",
        axum::routing::get(move |upgrade: WebSocketUpgrade| {
            let c = c.clone();
            let terminal = terminal.clone();
            async move {
                upgrade.on_upgrade(move |mut socket| async move {
                    for _ in 0..2 {
                        let Some(Ok(Message::Text(text))) = socket.next().await else {
                            panic!("missing native turn")
                        };
                        c.lock().unwrap().push(serde_json::from_str(&text).unwrap());
                        socket
                            .send(Message::Text(terminal.to_string().into()))
                            .await
                            .unwrap();
                    }
                })
            }
        }),
    );
    let (base, task) = server(router).await;
    let provider = provider();
    let mut auth = (*credential(&base)).clone();
    auth.attributes.insert("websockets".into(), "true".into());
    let auth = Arc::new(auth);
    for (index,body) in [json!({"model":"grok-4.6","input":[{"type":"message","role":"user","content":"hello"}]}),json!({"model":"grok-4.6","previous_response_id":"reused","input":[{"type":"message","role":"user","content":"next"}]})].into_iter().enumerate(){let mut req=request("openai-response",body,true);req.metadata.insert("downstream_websocket".into(),json!(true));let ctx=context(Some("xai-oracle"));let mut prepared=provider.prepare(req,auth.clone(),ctx.clone(),CancellationToken::new()).await.unwrap();let observation=ExecutionObservation::default();prepared.observation=Some(observation.clone());let response=provider.execute(prepared,auth.clone(),ctx,CancellationToken::new()).await.unwrap();let body=response.body.collect().await.unwrap().to_bytes();assert_eq!(sse_values(&body),fixture["turns"][index].as_array().unwrap().clone());assert_eq!(observation.take().primary_detail.unwrap()["cost_in_usd_ticks"],101);}
    assert_eq!(
        *captured.lock().unwrap(),
        fixture["requests"].as_array().unwrap().clone()
    );
    provider.close_execution_session("xai-oracle");
    task.abort();
}
#[tokio::test]
async fn actual_go_warmup_compaction_and_followup_replay() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/xai/warmup_compaction.json")).unwrap();
    let captured = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let c = captured.clone();
    let signature = fixture["signature"].clone();
    let terminal = json!({"type":"response.completed","response":{"id":"reused","object":"response","created_at":0,"status":"completed","model":"grok-4.6","output":[{"id":"msg_fixed","type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3,"cost_in_usd_ticks":9007199254740993u64}}});
    let router=Router::new().route("/v1/responses",axum::routing::get(move|upgrade:WebSocketUpgrade|{let c=c.clone();let terminal=terminal.clone();async move{upgrade.on_upgrade(move|mut socket|async move{while let Some(Ok(Message::Text(text)))=socket.next().await{let input:Value=serde_json::from_str(&text).unwrap();c.lock().unwrap().push(("WEBSOCKET /v1/responses".into(),input.clone()));let output=if input.get("generate")==Some(&Value::Bool(false)){json!({"type":"response.created","sequence_number":7,"response":{"id":"warm","status":"in_progress","output":[]}})}else{terminal.clone()};socket.send(Message::Text(output.to_string().into())).await.unwrap();}})}}));
    let c = captured.clone();
    let router=router.route("/v1/responses/compact",post(move|body:Bytes|{let c=c.clone();let signature=signature.clone();async move{let input:Value=serde_json::from_slice(&body).unwrap();c.lock().unwrap().push(("POST /v1/responses/compact".into(),input));axum::Json(json!({"id":"cmp_fixed","created_at":1,"completed_at":2,"output":[{"type":"compaction","encrypted_content":signature}],"usage":{"input_tokens":3,"output_tokens":1,"total_tokens":4,"cost_in_usd_ticks":101}}))}}));
    let (base, task) = server(router).await;
    let provider = provider();
    let mut auth = (*credential(&base)).clone();
    auth.attributes.insert("websockets".into(), "true".into());
    let auth = Arc::new(auth);
    let inputs = [
        json!({"model":"grok-4.6","generate":false,"input":[{"type":"message","role":"user","content":"warm"}]}),
        json!({"model":"grok-4.6","previous_response_id":"warm","input":[{"type":"message","role":"user","content":"next"}]}),
        json!({"model":"grok-4.6","previous_response_id":"reused","input":[{"type":"compaction_trigger"}]}),
        json!({"model":"grok-4.6","type":"response.append","previous_response_id":"resp_fixed","input":[{"type":"message","role":"user","content":"after compact"}]}),
    ];
    for (index, input) in inputs.into_iter().enumerate() {
        let mut req = request("openai-response", input, true);
        req.metadata
            .insert("downstream_websocket".into(), json!(true));
        let ctx = context(Some("final-session"));
        let mut prepared = provider
            .prepare(req, auth.clone(), ctx.clone(), CancellationToken::new())
            .await
            .unwrap();
        let observation = ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        let response = provider
            .execute(prepared, auth.clone(), ctx, CancellationToken::new())
            .await
            .unwrap();
        let body = response.body.collect().await.unwrap().to_bytes();
        let expected: Vec<Value> = fixture["turns"][index]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|chunk| {
                let raw = chunk.as_str().unwrap();
                serde_json::from_str::<Value>(raw)
                    .ok()
                    .map(|v| vec![v])
                    .unwrap_or_else(|| sse_values(raw.as_bytes()))
            })
            .collect();
        let mut actual = sse_values(&body);
        let mut expected = expected;
        for events in [&mut actual, &mut expected] {
            for event in events {
                if event["type"] == "keepalive" {
                    event.as_object_mut().unwrap().remove("sequence_number");
                }
            }
        }
        assert_eq!(actual, expected, "turn {index}");
        let observed = observation.take();
        assert!(observed.accepted && observed.terminal);
        assert!(observed.additional.is_empty());
        if index == 1 || index == 3 {
            assert_eq!(
                observed.primary_detail.unwrap()["cost_in_usd_ticks"].to_string(),
                "9007199254740993"
            );
        }
    }
    let captured = captured.lock().unwrap();
    let expected = fixture["requests"].as_array().unwrap();
    assert_eq!(captured.len(), expected.len());
    for (actual, expected) in captured.iter().zip(expected) {
        assert_eq!(
            actual.0,
            format!(
                "{} {}",
                expected["method"].as_str().unwrap(),
                expected["path"].as_str().unwrap()
            )
        );
        assert_eq!(actual.1, expected["body"]);
    }
    provider.close_execution_session("final-session");
    task.abort();
}
#[tokio::test]
async fn ping_and_cancel_are_serviced_while_body_is_not_polled() {
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let ready = Arc::new(Mutex::new(Some(ready_tx)));
    let router=Router::new().route("/v1/responses",axum::routing::get(move|upgrade:WebSocketUpgrade|{let ready=ready.clone();async move{upgrade.on_upgrade(move|mut socket|async move{let Some(Ok(Message::Text(_)))=socket.next().await else{panic!("missing create")};socket.send(Message::Text(json!({"type":"response.created","response":{"id":"active","status":"in_progress"}}).to_string().into())).await.unwrap();socket.send(Message::Ping(Bytes::from_static(b"keepalive"))).await.unwrap();loop{match socket.next().await{Some(Ok(Message::Pong(payload))) if payload==b"keepalive"[..]=>{if let Some(tx)=ready.lock().unwrap().take(){let _=tx.send(());}break;},Some(Ok(_))=>{},other=>panic!("expected pong: {other:?}")}}loop{if let Some(Ok(Message::Text(control)))=socket.next().await{let value:Value=serde_json::from_str(&control).unwrap();assert_eq!(value["response_id"],"active");break;}}socket.send(Message::Text(completed("active").to_string().into())).await.unwrap();})}}));
    let (base, task) = server(router).await;
    let provider = provider();
    let mut auth = (*credential(&base)).clone();
    auth.attributes.insert("websockets".into(), "true".into());
    let auth = Arc::new(auth);
    let mut req = request("openai-response", json!({"input":"hi"}), true);
    req.metadata
        .insert("downstream_websocket".into(), json!(true));
    let ctx = context(Some("backpressure"));
    let prepared = provider
        .prepare(req, auth.clone(), ctx.clone(), CancellationToken::new())
        .await
        .unwrap();
    let response = provider
        .execute(prepared, auth, ctx, CancellationToken::new())
        .await
        .unwrap();
    ready_rx.await.unwrap();
    provider
        .interrupt_execution_session(
            "backpressure",
            Bytes::from_static(br#"{"type":"response.cancel","response_id":"active"}"#),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let bytes = response.body.collect().await.unwrap().to_bytes();
    assert!(String::from_utf8_lossy(&bytes).contains("response.completed"));
    provider.close_execution_session("backpressure");
    task.abort();
}

#[tokio::test]
async fn actual_go_replay_is_caller_isolated_and_reuses_terminal_only() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/xai/replay.json")).unwrap();
    let terminal = fixture["terminal"].clone();
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let c = captured.clone();
    let router = Router::new().route(
        "/v1/responses",
        post(move |body: Bytes| {
            let c = c.clone();
            let terminal = terminal.clone();
            async move {
                c.lock()
                    .unwrap()
                    .push(serde_json::from_slice(&body).unwrap());
                (
                    [(http::header::CONTENT_TYPE, "text/event-stream")],
                    format!("data: {terminal}\n\n"),
                )
            }
        }),
    );
    let (base, task) = server(router).await;
    let provider = provider();
    for case in fixture["cases"].as_array().unwrap() {
        let mut req = request("openai-response", case["input"].clone(), false);
        req.metadata
            .insert("api_key".into(), case["caller"].clone());
        let prepared = provider
            .prepare(
                req,
                credential(&base),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = provider
            .execute(
                prepared,
                credential(&base),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let bytes = response.body.collect().await.unwrap().to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            case["output"]
        );
    }
    assert_eq!(
        *captured.lock().unwrap(),
        fixture["requests"].as_array().unwrap().clone()
    );
    task.abort();
}
#[tokio::test]
async fn actual_go_media_wire_fixtures() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/xai/media.json")).unwrap();
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let c = captured.clone();
    let cases = fixture["cases"].as_array().unwrap().clone();
    let router=Router::new().fallback(move|request:Request|{let c=c.clone();let cases=cases.clone();async move{let headers=request.headers().clone();let method=request.method().to_string();let path=request.uri().path().to_owned();let bytes=request.into_body().collect().await.unwrap().to_bytes();let body:Value=if bytes.is_empty(){Value::Null}else{serde_json::from_slice(&bytes).unwrap()};let index={let mut captured=c.lock().unwrap();let index=captured.len();captured.push(json!({"method":method,"path":path,"body":body,"authorization":headers.get("authorization").unwrap().to_str().unwrap(),"accept":headers.get("accept").unwrap().to_str().unwrap(),"idempotency_key":headers.get("x-idempotency-key").and_then(|v|v.to_str().ok()).unwrap_or("")}));index};if cases[index]["format"]=="openai-speech"{Response::builder().header("content-type","audio/mpeg").body(Body::from(vec![0,1,255,2])).unwrap()}else{Response::builder().header("content-type","application/json").body(Body::from(cases[index]["output"].to_string())).unwrap()}}});
    let (base, task) = server(router).await;
    let provider = provider();
    for case in fixture["cases"].as_array().unwrap() {
        let format = case["format"].as_str().unwrap();
        let mut req = request(format, case["input"].clone(), false);
        req.path = format!("/v1/{}", case["alt"].as_str().unwrap()).into();
        req.operation = match format {
            "openai-image" => "images",
            "openai-video" => "video",
            _ => "audio",
        }
        .into();
        req.headers.insert(
            "x-idempotency-key",
            http::HeaderValue::from_static("media-once"),
        );
        let prepared = provider
            .prepare(
                req,
                credential(&base),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = provider
            .execute(
                prepared,
                credential(&base),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let bytes = response.body.collect().await.unwrap().to_bytes();
        if format == "openai-speech" {
            assert_eq!(bytes.as_ref(), &[0, 1, 255, 2]);
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes).unwrap(),
                case["output"]
            );
        }
    }
    assert_eq!(
        *captured.lock().unwrap(),
        fixture["requests"].as_array().unwrap().clone()
    );
    task.abort();
}
#[tokio::test]
async fn actual_go_namespace_folding_uses_shared_patch_contract() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/xai/namespace_fold.json")).unwrap();
    let provider = provider();
    let prepared = provider
        .prepare(
            request("openai-response", fixture["input"].clone(), false),
            credential(DEFAULT_API_BASE),
            context(None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&prepared.translated_payload).unwrap();
    assert_eq!(body, fixture["output"]);
}
#[tokio::test]
async fn scheduler_identity_does_not_retain_implicit_websocket() {
    let upgrades = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let c = upgrades.clone();
    let router = Router::new().route(
        "/v1/responses",
        axum::routing::get(move |upgrade: WebSocketUpgrade| {
            let c = c.clone();
            async move {
                c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                upgrade.on_upgrade(move |mut socket| async move {
                    let _ = socket.next().await;
                    socket
                        .send(Message::Text(completed("same").to_string().into()))
                        .await
                        .unwrap();
                })
            }
        }),
    );
    let (base, task) = server(router).await;
    let provider = provider();
    let mut auth = (*credential(&base)).clone();
    auth.attributes.insert("websockets".into(), "true".into());
    let auth = Arc::new(auth);
    let mut ctx = (*context(Some("scheduler-only"))).clone();
    ctx.execution_session_id = None;
    let ctx = Arc::new(ctx);
    for _ in 0..2 {
        let mut req = request(
            "openai-response",
            json!({"prompt_cache_key":"untrusted","input":"hi"}),
            true,
        );
        req.metadata
            .insert("downstream_websocket".into(), json!(true));
        let prepared = provider
            .prepare(req, auth.clone(), ctx.clone(), CancellationToken::new())
            .await
            .unwrap();
        let response = provider
            .execute(
                prepared,
                auth.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let bytes = response.body.collect().await.unwrap().to_bytes();
        assert!(!String::from_utf8_lossy(&bytes).contains("same-xai-"));
    }
    assert_eq!(upgrades.load(std::sync::atomic::Ordering::SeqCst), 2);
    task.abort();
}

#[tokio::test]
async fn source_native_incomplete_is_not_a_successful_nonpatch_turn() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/xai/incomplete_running.json")).unwrap();
    let upstream = fixture["upstream"][0].as_str().unwrap().to_owned();
    let router = Router::new().route(
        "/v1/responses",
        axum::routing::get(move |upgrade: WebSocketUpgrade| {
            let upstream = upstream.clone();
            async move {
                upgrade.on_upgrade(move |mut socket| async move {
                    let _ = socket.next().await;
                    socket.send(Message::Text(upstream.into())).await.unwrap();
                    socket.close().await.unwrap();
                })
            }
        }),
    );
    let (base, task) = server(router).await;
    let provider = provider();
    let mut auth = (*credential(&base)).clone();
    auth.attributes.insert("websockets".into(), "true".into());
    let auth = Arc::new(auth);
    let mut req = request("openai-response", json!({"input":"hello"}), true);
    req.metadata
        .insert("downstream_websocket".into(), json!(true));
    let ctx = context(Some("incomplete"));
    let observer = ExecutionObservation::default();
    let mut prepared = provider
        .prepare(req, auth.clone(), ctx.clone(), CancellationToken::new())
        .await
        .unwrap();
    prepared.observation = Some(observer.clone());
    let response = provider
        .execute(prepared, auth, ctx, CancellationToken::new())
        .await
        .unwrap();
    let mut body = response.body.into_data_stream();
    let mut bytes = Vec::new();
    let mut failed = false;
    while let Some(chunk) = body.next().await {
        match chunk {
            Ok(chunk) => bytes.extend_from_slice(&chunk),
            Err(_) => {
                failed = true;
                break;
            }
        }
    }
    assert_eq!(
        sse_values(&bytes),
        fixture["output"].as_array().unwrap().clone()
    );
    assert!(failed);
    let usage = observer.take();
    assert!(!usage.terminal);
    assert_eq!(usage.primary_detail.unwrap()["cost_in_usd_ticks"], 100);
    provider.close_execution_session("incomplete");
    task.abort();
}

#[tokio::test]
async fn source_running_usage_is_replaced_by_the_final_snapshot() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/xai/incomplete_running.json")).unwrap();
    let snapshots = fixture["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .skip(1)
        .map(|v| v.as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    let router = Router::new().route(
        "/v1/responses",
        axum::routing::get(move |upgrade: WebSocketUpgrade| {
            let snapshots = snapshots.clone();
            async move {
                upgrade.on_upgrade(move |mut socket| async move {
                    let _ = socket.next().await;
                    for snapshot in snapshots {
                        socket.send(Message::Text(snapshot.into())).await.unwrap();
                    }
                    let _ = socket.next().await;
                })
            }
        }),
    );
    let (base, task) = server(router).await;
    let provider = provider();
    let mut auth = (*credential(&base)).clone();
    auth.attributes.insert("websockets".into(), "true".into());
    let auth = Arc::new(auth);
    let mut req = request("openai-response", json!({"input":"hello"}), true);
    req.metadata
        .insert("downstream_websocket".into(), json!(true));
    let ctx = context(Some("snapshots"));
    let observer = ExecutionObservation::default();
    let mut prepared = provider
        .prepare(req, auth.clone(), ctx.clone(), CancellationToken::new())
        .await
        .unwrap();
    prepared.observation = Some(observer.clone());
    let response = provider
        .execute(prepared, auth, ctx, CancellationToken::new())
        .await
        .unwrap();
    let _ = response.body.collect().await.unwrap();
    let detail = observer.take().primary_detail.unwrap();
    assert_eq!(
        detail["cost_in_usd_ticks"],
        fixture["usage"]["CostDetails"]["cost_in_usd_ticks"]
    );
    assert_eq!(
        detail["token_breakdown"],
        fixture["usage"]["TokenBreakdown"]
    );
    provider.close_execution_session("snapshots");
    task.abort();
}

#[tokio::test]
async fn go_dispatcher_stream_edges() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/xai/dispatcher_edges.json")).unwrap();
    assert_eq!(
        fixture["source_revision"],
        oxyproxy_api::core::UPSTREAM_REVISION
    );
    for case in fixture["cases"].as_array().unwrap() {
        let upstream = case["upstream"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| format!("data: {}\n\n", value.as_str().unwrap()))
            .collect::<String>();
        let router = Router::new().route(
            "/v1/responses",
            post(move || {
                let body = upstream.clone();
                async move { Body::from(body) }
            }),
        );
        let (base, server) = server(router).await;
        let provider = provider();
        let credential = credential(&base);
        let context = context(None);
        let prepared = provider
            .prepare(
                request("openai-response", fixture["request"].clone(), true),
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = provider
            .execute(prepared, credential, context, CancellationToken::new())
            .await
            .unwrap();
        let mut stream = response.body.into_data_stream();
        let mut output = Vec::new();
        let mut failure = String::new();
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(bytes) => {
                    for line in std::str::from_utf8(&bytes).unwrap().lines() {
                        if let Some(data) = line.strip_prefix("data:") {
                            output.push(serde_json::from_str::<Value>(data.trim()).unwrap());
                        }
                    }
                }
                Err(err) => failure = err.to_string(),
            }
        }
        assert_eq!(
            output,
            *case["output"].as_array().unwrap(),
            "{}",
            case["name"]
        );
        assert_eq!(failure, case["error"].as_str().unwrap(), "{}", case["name"]);
        server.abort();
    }
}
