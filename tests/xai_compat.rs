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
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use oxyproxy_api::plugin::{NativePlugin, TranslationHooks, adapters::PluginAdapter};
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionObservation, ExecutionRequest, RequestContext, ScopeSnapshot,
    },
    providers::xai::{CLI_CHAT_BASE, DEFAULT_API_BASE, XaiProvider},
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    process::Command,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
#[tokio::test]
async fn native_normalizer_configuration_updates_drive_xai_thinking() {
    let directory = tempfile::tempdir().unwrap();
    let source = r#"
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef struct {void *ptr;size_t len;} buffer;
typedef struct {uint32_t abi;void *ctx;int(*call)(void*,const char*,const uint8_t*,size_t,buffer*);void(*free_buffer)(void*,size_t);} host_api;
typedef struct {uint32_t abi;int(*call)(const char*,const uint8_t*,size_t,buffer*);void(*free_buffer)(void*,size_t);void(*shutdown)(void);} plugin_api;
static const host_api *host;
static int reply(buffer*out,const char*s){out->len=strlen(s);out->ptr=malloc(out->len);memcpy(out->ptr,s,out->len);return 0;}
static void release(void*p,size_t n){(void)n;free(p);}
static void stop(void){}
static int call(const char*method,const uint8_t*request,size_t len,buffer*out){
 (void)request;(void)len;
 if(!strcmp(method,"plugin.register"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"xai-normalizer\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"request_normalizer\":true}}}");
 if(!strcmp(method,"request.normalize"))return reply(out,"{\"ok\":true,\"result\":{\"Body\":\"NORMALIZED_BODY\"}}");
 return reply(out,"{\"ok\":true,\"result\":null}");
}
int cliproxy_plugin_init(const host_api*api,plugin_api*out){host=api;out->abi=1;out->call=call;out->free_buffer=release;out->shutdown=stop;return 0;}
"#;
    for (normalized_input, expected) in [
        (
            json!([{"type":"message","role":"user","content":"hello"}]),
            "medium",
        ),
        (
            json!([{"type":"configuration_update","reasoning":{"effort":"high"}},{"type":"message","role":"user","content":"hello"}]),
            "high",
        ),
    ] {
        let normalized_body = json!({"reasoning":{"effort":"medium"},"input":normalized_input});
        let source = source.replace(
            "NORMALIZED_BODY",
            &STANDARD.encode(normalized_body.to_string()),
        );
        let fixture = directory.path().join("xai_normalizer.c");
        let library = directory.path().join(if cfg!(target_os = "macos") {
            "xai_normalizer.dylib"
        } else {
            "xai_normalizer.so"
        });
        std::fs::write(&fixture, source).unwrap();
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg(&fixture)
            .arg("-o")
            .arg(&library)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let native = NativePlugin::load(
            "xai-normalizer",
            &library,
            Arc::new(|_, _, _| Ok(b"{}".to_vec())),
        )
        .unwrap();
        let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
            .await
            .unwrap();
        let mut ctx = (*context(None)).clone();
        ctx.requested_model = "grok-4.5".into();
        ctx.translation_hooks = Some(Arc::new(TranslationHooks::new(Arc::from([adapter]))));
        let prepared = provider()
            .prepare(
                {
                    let mut request = request(
                        "openai-response",
                        json!({
                            "reasoning":{"effort":"medium"},
                            "input":[
                                {"type":"configuration_update","reasoning":{"effort":"low"}},
                                {"type":"message","role":"user","content":"hello"}
                            ]
                        }),
                        false,
                    );
                    request.model = "grok-4.5".into();
                    request
                },
                credential(DEFAULT_API_BASE),
                Arc::new(ctx),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(prepared.metadata["reasoning_effort"], expected);
    }
}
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
        access: Default::default(),
        client_metadata: Default::default(),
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
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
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
        assert!(observed.first_byte.is_some());
        assert_eq!(
            observed.primary_detail.as_ref().unwrap()["response_model"],
            "grok-4.6"
        );
        let detail = observed.primary_detail.unwrap();
        assert_eq!(detail["cost_in_usd_ticks"], 101);
        provider.update_config(Arc::new(json!({})));
    }
    task.abort();
}
#[tokio::test]
async fn accepted_truncation_preserves_incomplete_usage_observation() {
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
    auth.metadata.insert("websockets".into(), json!("true"));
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
        let usage = observer.take();
        assert!(usage.terminal && usage.first_byte.is_some());
        assert_eq!(usage.primary_detail.unwrap()["response_model"], "grok-4.6");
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
    assert_eq!(
        response.headers[http::header::CONTENT_TYPE],
        "text/event-stream"
    );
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
        assert_eq!(
            response.metadata.get("upstream_websocket"),
            Some(&json!(true)),
            "turn {index}"
        );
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
            .insert("api_key".into(), json!("untrusted-request-key"));
        let mut ctx = context(None);
        Arc::get_mut(&mut ctx).unwrap().client_key_hash = case["caller"]
            .as_str()
            .filter(|caller| !caller.is_empty())
            .map(|caller| Sha256::digest(caller.as_bytes()).into());
        let prepared = provider
            .prepare(req, credential(&base), ctx, CancellationToken::new())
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

#[tokio::test]
async fn adjacent_json_and_multiline_sse_reach_responses_and_chat_consumers() {
    for multiline in [false, true] {
        let created =
            json!({"type":"response.created","response":{"id":"r","model":"grok-served"}});
        let delta = json!({"type":"response.output_text.delta","delta":"ok","response_id":"r","output_index":0,"content_index":0});
        let mut terminal = completed("r");
        terminal["response"]
            .as_object_mut()
            .unwrap()
            .remove("model");
        let terminal = terminal.to_string();
        let terminal = if multiline {
            terminal.replacen(",\"type\":", ",\ndata: \"type\":", 1)
        } else {
            terminal
        };
        let wire = format!("data: {created}\ndata: {delta}\ndata: {terminal}\n\n");
        let router = Router::new().route(
            "/v1/responses",
            post(move || {
                let wire = wire.clone();
                async move {
                    let bytes = Bytes::from(wire);
                    let split = bytes.len() / 2;
                    Response::builder()
                        .header(http::header::CONTENT_TYPE, "text/event-stream")
                        .body(Body::from_stream(futures_util::stream::iter([
                            Ok::<_, std::io::Error>(bytes.slice(..split)),
                            Ok(bytes.slice(split..)),
                        ])))
                        .unwrap()
                }
            }),
        );
        let (base, task) = server(router).await;
        let provider = provider();
        for format in ["openai-response", "openai"] {
            for stream in [false, true] {
                let input = if format == "openai" {
                    json!({"messages":[{"role":"user","content":"hello"}]})
                } else {
                    json!({"input":"hello"})
                };
                let observer = ExecutionObservation::default();
                let mut prepared = provider
                    .prepare(
                        request(format, input, stream),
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
                let bytes = response.body.collect().await.unwrap().to_bytes();
                assert!(
                    String::from_utf8_lossy(&bytes).contains("ok"),
                    "{format} stream={stream} multiline={multiline}"
                );
                if !stream {
                    serde_json::from_slice::<Value>(&bytes).unwrap();
                }
                let observed = observer.take();
                assert!(observed.accepted && observed.terminal && observed.first_byte.is_some());
                let detail = observed.primary_detail.unwrap();
                assert_eq!(detail["cost_in_usd_ticks"], 101);
                assert_eq!(detail["response_model"], "grok-served");
            }
        }
        task.abort();
    }
}

#[tokio::test]
async fn first_sse_rejection_keeps_bootstrap_replay_permission_and_terminal_observation() {
    use oxyproxy_api::core::{ReplayDisposition, stream_preparation::AttemptStreamPreparation};

    for event in [
        json!({"type":"error","status":429,"error":{"code":"rate_limit_exceeded","message":"busy"}}),
        json!({"type":"response.failed","response":{"error":{"type":"rate_limit_error","message":"busy"}}}),
    ] {
        let router = Router::new().route(
            "/v1/responses",
            post(move || {
                let event = event.clone();
                async move {
                    (
                        [(http::header::CONTENT_TYPE, "text/event-stream")],
                        format!("data: {event}\n\n"),
                    )
                }
            }),
        );
        let (base, task) = server(router).await;
        let provider = provider();
        for stream in [false, true] {
            let observer = ExecutionObservation::default();
            let mut prepared = provider
                .prepare(
                    request("openai-response", json!({"input":"hello"}), stream),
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
                .await;
            let error = if stream {
                AttemptStreamPreparation::untracked(response.unwrap())
                    .bootstrap()
                    .await
                    .err()
                    .unwrap()
                    .error
            } else {
                response.err().unwrap()
            };
            assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
            assert!(error.accepted && !error.stream_truncated && !error.request_scoped);
            assert_eq!(error.replay, ReplayDisposition::StructuredRejection);
            let observed = observer.take();
            assert!(observed.accepted && observed.terminal && observed.first_byte.is_some());
        }
        task.abort();
    }
}

#[tokio::test]
async fn trigger_compaction_is_stream_only_and_explicit_compact_remains_json() {
    let router = Router::new()
        .route("/v1/responses", post(|| async {
            ([(http::header::CONTENT_TYPE, "text/event-stream")], format!("data: {}\n\n", completed("r")))
        }))
        .route("/v1/responses/compact", post(|| async {
            axum::Json(json!({"id":"cmp_fixed","output":[{"type":"compaction","encrypted_content":"opaque"}]}))
        }));
    let (base, task) = server(router).await;
    let provider = provider();
    for (stream, explicit, compact) in [
        (false, false, false),
        (true, false, true),
        (false, true, true),
    ] {
        let mut req = request(
            "openai-response",
            json!({"input":[{"type":"compaction_trigger"}]}),
            stream,
        );
        if explicit {
            req.path = "/v1/responses/compact".into();
        }
        let prepared = provider
            .prepare(
                req,
                credential(&base),
                context(None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            prepared.request.url.path(),
            if compact {
                "/v1/responses/compact"
            } else {
                "/v1/responses"
            }
        );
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
        if stream {
            assert_eq!(sse_values(&bytes).len(), 6);
        } else {
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["id"], if explicit { "cmp_fixed" } else { "r" });
        }
    }
    let mut req = request(
        "openai-response",
        json!({"input":[{"type":"compaction_trigger"}]}),
        true,
    );
    req.path = "/v1/responses/compact".into();
    let error = provider
        .prepare(
            req,
            credential(&base),
            context(None),
            CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    task.abort();
}

#[tokio::test]
async fn final_payload_override_drives_reasoning_effort_usage_metadata() {
    let provider = provider();
    provider.update_config(Arc::new(json!({"payload":{"override":[{"models":[{"name":"*"}],"params":{"reasoning.effort":"low","service_tier":"priority"}}]}})));
    let mut req = request(
        "openai-response",
        json!({"input":"hello","reasoning":{"effort":"high"}}),
        false,
    );
    req.metadata
        .insert("reasoning_effort".into(), json!("stale"));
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
    assert_eq!(body["reasoning"]["effort"], "low");
    assert_eq!(prepared.metadata["reasoning_effort"], "low");
    assert_eq!(prepared.service_tier.as_ref(), "priority");
}

#[tokio::test]
async fn home_websocket_string_metadata_respects_attribute_precedence() {
    let provider = provider();
    for (metadata, attribute, websocket) in [
        ("true", None, true),
        ("false", None, false),
        ("true", Some("false"), false),
        ("false", Some("true"), true),
    ] {
        let mut auth = (*credential(DEFAULT_API_BASE)).clone();
        auth.metadata.insert("websockets".into(), json!(metadata));
        if let Some(attribute) = attribute {
            auth.attributes
                .insert("websockets".into(), attribute.into());
        }
        let mut req = request("openai-response", json!({"input":"hello"}), true);
        req.metadata
            .insert("downstream_websocket".into(), json!(true));
        let prepared = provider
            .prepare(req, Arc::new(auth), context(None), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            prepared.request.url.scheme(),
            if websocket { "wss" } else { "https" }
        );
    }
}

#[tokio::test]
async fn model_support_errors_fall_back_but_invalid_input_stops_before_second_credential() {
    use oxyproxy_api::{
        config::Config,
        core::coordinator::Coordinator,
        providers::ProviderExecutor,
        registry::{ModelInfo, ModelRegistry},
        runtime::RuntimeTasks,
        scheduler::{Scheduler, SchedulerConfig, Strategy},
    };

    for status in [StatusCode::BAD_REQUEST, StatusCode::UNPROCESSABLE_ENTITY] {
        for (code, fallback) in [("model_not_supported", true), ("invalid_input", false)] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let captured = calls.clone();
            let router = Router::new().route(
                "/v1/responses",
                post(move |headers: HeaderMap| {
                    let captured = captured.clone();
                    async move {
                        let key = headers[http::header::AUTHORIZATION]
                            .to_str()
                            .unwrap()
                            .to_owned();
                        captured.lock().unwrap().push(key.clone());
                        if key == "Bearer a" {
                            Response::builder()
                                .status(status)
                                .header(http::header::CONTENT_TYPE, "application/json")
                                .body(Body::from(
                                    json!({"error":{"code":code,"message":code}}).to_string(),
                                ))
                                .unwrap()
                        } else {
                            Response::builder()
                                .header(http::header::CONTENT_TYPE, "text/event-stream")
                                .body(Body::from(format!("data: {}\n\n", completed("fallback"))))
                                .unwrap()
                        }
                    }
                }),
            );
            let (base, task) = server(router).await;
            let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
                strategy: Strategy::FillFirst,
                ..Default::default()
            }));
            let registry = Arc::new(ModelRegistry::default());
            for id in ["a", "b"] {
                let mut auth = (*credential(&base)).clone();
                auth.id = id.into();
                auth.status = "active".into();
                auth.capacity = 1;
                auth.models = Arc::from([Arc::from("grok-4.6")]);
                auth.attributes.insert("api_key".into(), id.into());
                registry.register(
                    auth.id.clone(),
                    auth.provider.clone(),
                    Arc::from([Arc::new(ModelInfo {
                        id: "grok-4.6".into(),
                        ..Default::default()
                    })]),
                );
                scheduler.register(Arc::new(auth)).unwrap();
            }
            let coordinator = Coordinator::new(
                Arc::new(Config::parse_yaml(b"port: 0\n").unwrap()),
                scheduler.clone(),
                registry,
                Arc::new(RuntimeTasks::default()),
            );
            coordinator.register_executor(
                "xai".into(),
                Arc::new(ProviderExecutor::Xai(Arc::new(XaiProvider::new(
                    Arc::new(Transport::new(TransportConfig::default()).unwrap()),
                    Arc::new(json!({})),
                    Arc::new(Catalogs::embedded().unwrap()),
                    None,
                )))),
            );
            let result = coordinator
                .execute(
                    request("openai-response", json!({"input":"hello"}), false),
                    context(None),
                    CancellationToken::new(),
                )
                .await;
            if fallback {
                let body = result.unwrap().body.collect().await.unwrap().to_bytes();
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap()["id"],
                    "fallback"
                );
                assert_eq!(*calls.lock().unwrap(), ["Bearer a", "Bearer b"]);
                assert!(
                    scheduler
                        .cooldown_state(std::time::Instant::now(), chrono::Utc::now())
                        .iter()
                        .any(|record| record["auth_id"] == "a" && record["model"] == "grok-4.6")
                );
            } else {
                let error = result.err().unwrap();
                assert_eq!(error.status, status);
                assert!(error.request_scoped);
                assert_eq!(*calls.lock().unwrap(), ["Bearer a"]);
                assert!(
                    scheduler
                        .cooldown_state(std::time::Instant::now(), chrono::Utc::now())
                        .is_empty()
                );
            }
            task.abort();
        }
    }
}

#[tokio::test]
async fn rejection_after_generation_started_does_not_grant_replay_permission() {
    use oxyproxy_api::core::ReplayDisposition;

    let router = Router::new().route("/v1/responses", post(|| async {
        ([(http::header::CONTENT_TYPE, "text/event-stream")],
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\ndata: {\"type\":\"error\",\"status\":429,\"error\":{\"code\":\"rate_limit_exceeded\"}}\n\n")
    }));
    let (base, task) = server(router).await;
    let provider = provider();
    let observer = ExecutionObservation::default();
    let mut prepared = provider
        .prepare(
            request("openai-response", json!({"input":"hello"}), false),
            credential(&base),
            context(None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    prepared.observation = Some(observer.clone());
    let error = provider
        .execute(
            prepared,
            credential(&base),
            context(None),
            CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
    assert!(error.accepted);
    assert_ne!(error.replay, ReplayDisposition::StructuredRejection);
    assert!(observer.take().terminal);
    task.abort();
}

#[tokio::test]
async fn upstream_model_observation_rejects_nonstring_and_oversized_names() {
    for model in [json!(123), json!("x".repeat(129))] {
        let mut terminal = completed("r");
        terminal["response"]["model"] = model;
        let router = Router::new().route(
            "/v1/responses",
            post(move || {
                let terminal = terminal.clone();
                async move {
                    (
                        [(http::header::CONTENT_TYPE, "text/event-stream")],
                        format!("data: {terminal}\n\n"),
                    )
                }
            }),
        );
        let (base, task) = server(router).await;
        let provider = provider();
        let observer = ExecutionObservation::default();
        let mut prepared = provider
            .prepare(
                request("openai-response", json!({"input":"hello"}), false),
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
        let _ = response.body.collect().await.unwrap();
        let detail = observer.take().primary_detail.unwrap();
        assert!(detail.get("response_model").is_none());
        assert_eq!(detail["cost_in_usd_ticks"], 101);
        task.abort();
    }
}
