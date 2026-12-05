use axum::{
    Router,
    body::{Body, to_bytes},
    response::Response,
    routing::any,
};
use bytes::Bytes;
use http::{HeaderMap, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, coordinator::Coordinator},
    http::public::{media::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    providers::{
        ProviderExecutor, codex::CodexProvider, openai::OpenAiCompatProvider, xai::XaiProvider,
    },
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::{Scheduler, SchedulerConfig},
    store::Store,
    transport::Transport,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};
use tokio::sync::mpsc;
use tower::ServiceExt;

struct WireRequest {
    path: String,
    headers: HeaderMap,
    body: Bytes,
}
struct Fixture {
    directory: tempfile::TempDir,
    state: Arc<PublicState>,
    app: Router,
    received: mpsc::UnboundedReceiver<WireRequest>,
    cdn: mpsc::UnboundedReceiver<HeaderMap>,
    cancelled: mpsc::UnboundedReceiver<()>,
    servers: Vec<tokio::task::JoinHandle<()>>,
}
struct BodyDrop(mpsc::UnboundedSender<()>);
impl Drop for BodyDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}
impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let (cdn_send, cdn) = mpsc::unbounded_channel();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cdn_url = format!("http://{}/movie.mp4", listener.local_addr().unwrap());
        let cdn_app = Router::new().fallback(any(move |headers: HeaderMap| {
            let sender = cdn_send.clone();
            async move {
                sender.send(headers).unwrap();
                Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header("content-type", "video/mp4")
                    .header("etag", "\"movie\"")
                    .header("content-disposition", "attachment; filename=movie.mp4")
                    .header("x-do-not-copy", "private")
                    .body(Body::from(Bytes::from_static(b"\0\0\0\x18ftypmp42\0\xff")))
                    .unwrap()
            }
        }));
        let cdn_server = tokio::spawn(async move {
            axum::serve(listener, cdn_app).await.unwrap();
        });
        let (sender, received) = mpsc::unbounded_channel();
        let (cancel_send, cancelled) = mpsc::unbounded_channel();
        let upstream=Router::new().fallback(any(move |request:Request<Body>|{let sender=sender.clone();let cdn_url=cdn_url.clone();let cancel_send=cancel_send.clone();async move{
            let path=request.uri().path().to_owned();let headers=request.headers().clone();let body=to_bytes(request.into_body(),1<<20).await.unwrap();
            let value=serde_json::from_slice::<Value>(&body).unwrap_or(Value::Null);
            sender.send(WireRequest{path:path.clone(),headers,body}).unwrap();
            if value["prompt"]=="fail-image" { return Response::builder().status(StatusCode::TOO_MANY_REQUESTS).header("content-type","application/json").header("retry-after","7").body(Body::from("{\"error\":{\"message\":\"media quota\",\"type\":\"rate_limit_error\"}}")).unwrap(); }
            if value["prompt"]=="cancel-image" {
                let body=futures_util::stream::unfold((false,BodyDrop(cancel_send)),|(sent,guard)|async move {
                    if sent { std::future::pending().await } else { Some((Ok::<_,std::io::Error>(Bytes::from_static(b"event: image_generation.partial_image\ndata: {\"type\":\"image_generation.partial_image\",\"b64_json\":\"AA==\",\"partial_image_index\":0}\n\n")),(true,guard))) }
                });
                return Response::builder().header("content-type","text/event-stream").body(Body::from_stream(body)).unwrap();
            }
            if path=="/tts"{return Response::builder().header("content-type","application/octet-stream").body(Body::from(Bytes::from_static(b"ID3\0\xffaudio"))).unwrap();}
            let value=if path.starts_with("/videos/")&&path!="/videos/generations"&&path!="/videos/edits"&&path!="/videos/extensions"{
                json!({"status":"done","video":{"url":cdn_url,"duration":9},"created_at":123})
            }else if path.starts_with("/videos/"){json!({"request_id":"job-1","status":"pending"})}
            else if value["stream"]==true{
                return Response::builder().header("content-type","text/event-stream").body(Body::from("event: image_generation.partial_image\ndata: {\"type\":\"image_generation.partial_image\",\"b64_json\":\"AA==\",\"partial_image_index\":0}\n\nevent: image_generation.completed\ndata: {\"type\":\"image_generation.completed\",\"b64_json\":\"BB==\",\"usage\":{\"total_tokens\":10,\"input_tokens\":4,\"output_tokens\":6}}\n\n")).unwrap();
            }else{json!({"created":123,"data":[{"b64_json":"aW1hZ2U=","mime_type":"image/webp","revised_prompt":"revised"}],"usage":{"input_tokens":4,"output_tokens":6,"total_tokens":10}})};
            Response::builder().header("content-type","application/json").body(Body::from(value.to_string())).unwrap()
        }}));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, upstream).await.unwrap();
        });
        let config = Arc::new(
            Config::parse_yaml(
                b"port: 0\napi-keys: [client-secret]\nnonstream-keepalive-interval: 1\n",
            )
            .unwrap(),
        );
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
        let registry = Arc::new(ModelRegistry::default());
        for (id, provider, models) in [
            ("image", "wire", vec!["wire-image"]),
            ("codex", "codex", vec!["gpt-image-2"]),
            (
                "xai",
                "xai",
                vec![
                    "grok-imagine-video",
                    "grok-imagine-video-1.5",
                    "grok-tts",
                    "grok-imagine-image",
                ],
            ),
        ] {
            scheduler
                .register(Arc::new(CredentialSnapshot {
                    id: id.into(),
                    provider: provider.into(),
                    status: "active".into(),
                    proxy_url: "direct".into(),
                    capacity: 8,
                    models: models.iter().map(|m| Arc::from(*m)).collect(),
                    attributes: BTreeMap::from([
                        ("api_key".into(), "upstream-secret".into()),
                        ("base_url".into(), base.clone()),
                        (
                            "header:x-credential-only".into(),
                            "private-credential-header".into(),
                        ),
                    ]),
                    ..Default::default()
                }))
                .unwrap();
            registry.register(
                id.into(),
                provider.into(),
                models
                    .into_iter()
                    .map(|model| {
                        Arc::new(ModelInfo {
                            id: model.into(),
                            kind: if provider == "wire" {
                                "openai-image".into()
                            } else {
                                "".into()
                            },
                            ..Default::default()
                        })
                    })
                    .collect(),
            );
        }
        let store = Store::open(directory.path().join("ledger.sqlite3")).unwrap();
        store
            .upsert_config_keys(
                vec![("client-secret".into(), None)],
                chrono::Utc::now().timestamp(),
            )
            .await
            .unwrap();
        store
            .set_inventory(oxyproxy_api::store::Inventory {
                providers: ["wire", "codex", "xai"]
                    .into_iter()
                    .map(|id| oxyproxy_api::store::ProviderInfo {
                        provider_id: id.into(),
                        display_name: id.into(),
                    })
                    .collect(),
                credentials: scheduler
                    .credentials()
                    .iter()
                    .map(|c| oxyproxy_api::store::CredentialInfo {
                        credential_id: c.id.to_string(),
                        provider_id: c.provider.to_string(),
                        name: c.id.to_string(),
                        auth_index: c.id.to_string(),
                    })
                    .collect(),
            })
            .await
            .unwrap();
        let coordinator = Arc::new(Coordinator::new(
            config.clone(),
            scheduler,
            registry,
            Some(store),
            Arc::new(RuntimeTasks::default()),
        ));
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        let transport = Arc::new(Transport::new(Default::default()).unwrap());
        coordinator.register_executor(
            "wire".into(),
            Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
                "wire".into(),
                transport.clone(),
                None,
                Arc::new(json!({})),
                catalogs.clone(),
                None,
            ))),
        );
        coordinator.register_executor(
            "codex".into(),
            Arc::new(ProviderExecutor::Codex(CodexProvider::new(
                transport.clone(),
                None,
                None,
                Arc::new(json!({})),
                catalogs.clone(),
                None,
            ))),
        );
        coordinator.register_executor(
            "xai".into(),
            Arc::new(ProviderExecutor::Xai(XaiProvider::new(
                transport,
                Arc::new(json!({})),
                catalogs.clone(),
                None,
            ))),
        );
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: true,
            commercial_mode: false,
            error_logs_max_files: 10,
            logs_max_total_size_mb: 0,
            directory: directory.path().join("logs"),
            version: "fixture".into(),
        }));
        coordinator.set_logger(logger.clone());
        let state = Arc::new(PublicState {
            coordinator,
            logger,
            config: Arc::new(RwLock::new(config)),
            catalogs,
            home: None,
            plugins: Arc::new(RwLock::new(Arc::from([]))),
        });
        let app = routes(state.clone());
        Self {
            directory,
            state,
            app,
            received,
            cdn,
            cancelled,
            servers: vec![server, cdn_server],
        }
    }
    async fn call(&self, path: &str, ct: &str, body: impl Into<Body>) -> Response {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.app.clone().oneshot(
                Request::post(path)
                    .header("authorization", "Bearer client-secret")
                    .header("content-type", ct)
                    .body(body.into())
                    .unwrap(),
            ),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "media handler timed out; attempts={} inflight={:?}",
                self.attempts(),
                self.state.coordinator.in_flight_snapshot()
            )
        })
        .unwrap()
    }
    async fn get(&self, path: &str) -> Response {
        self.app
            .clone()
            .oneshot(
                Request::get(path)
                    .header("authorization", "Bearer client-secret")
                    .header("cookie", "downstream=private")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
    }
    async fn wire(&mut self) -> WireRequest {
        tokio::time::timeout(std::time::Duration::from_secs(3), self.received.recv())
            .await
            .unwrap()
            .unwrap()
    }
    fn attempts(&self) -> i64 {
        rusqlite::Connection::open(self.directory.path().join("ledger.sqlite3"))
            .unwrap()
            .query_row("SELECT count(*) FROM attempts", [], |row| row.get(0))
            .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        for server in &self.servers {
            server.abort();
        }
    }
}
async fn bytes(response: Response) -> Bytes {
    let status = response.status();
    let bytes = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        to_bytes(response.into_body(), 1 << 20),
    )
    .await
    .expect("media body timed out")
    .unwrap();
    assert!(
        status.is_success(),
        "{status}: {}",
        String::from_utf8_lossy(&bytes)
    );
    bytes
}
async fn output(response: Response) -> Value {
    serde_json::from_slice(&bytes(response).await).unwrap()
}
fn multipart(model: &str) -> Bytes {
    Bytes::from([format!("--CaseSensitiveBoundary\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{model}\r\n--CaseSensitiveBoundary\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\nedit\r\n--CaseSensitiveBoundary\r\nContent-Disposition: form-data; name=\"image\"; filename=\"a.png\"\r\nContent-Type: image/png\r\n\r\n").as_bytes(),b"\x89PNG\0\xff",b"\r\n--CaseSensitiveBoundary\r\nContent-Disposition: form-data; name=\"mask\"; filename=\"mask.png\"\r\nContent-Type: image/png\r\n\r\nmask\0\xff\r\n--CaseSensitiveBoundary--\r\n"].concat())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_images_generation_reaches_real_transport() {
    let mut f = Fixture::new().await;
    let out = output(
        f.call(
            "/v1/images/generations",
            "application/json",
            json!({"model":"wire-image","prompt":"draw","n":2,"unknown":"kept"}).to_string(),
        )
        .await,
    )
    .await;
    assert_eq!(out["data"][0]["b64_json"], "aW1hZ2U=");
    let wire = f.wire().await;
    assert_eq!(wire.path, "/images/generations");
    assert_eq!(wire.headers["authorization"], "Bearer upstream-secret");
    let payload: Value = serde_json::from_slice(&wire.body).unwrap();
    assert_eq!(payload["unknown"], "kept");
    f.state.coordinator.tasks.join().await.unwrap();
    assert_eq!(f.attempts(), 1);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_and_multipart_edits_preserve_binary_files_and_original_capture() {
    let mut f = Fixture::new().await;
    output(f.call("/v1/images/edits","application/json",json!({"model":"wire-image","prompt":"edit","image":"https://fixture.invalid/ref.png","mask":{"image_url":"https://fixture.invalid/mask"},"extra":true}).to_string()).await).await;
    let wire = f.wire().await;
    assert_eq!(wire.path, "/images/edits");
    assert_eq!(
        serde_json::from_slice::<Value>(&wire.body).unwrap()["extra"],
        true
    );
    let raw = multipart("wire-image");
    output(
        f.call(
            "/v1/images/edits",
            "multipart/form-data; boundary=CaseSensitiveBoundary",
            raw.clone(),
        )
        .await,
    )
    .await;
    let wire = f.wire().await;
    let boundary = multer::parse_boundary(wire.headers["content-type"].to_str().unwrap()).unwrap();
    let input = futures_util::stream::once(async move { Ok::<_, std::io::Error>(wire.body) });
    let mut parts = multer::Multipart::new(input, boundary);
    let mut files = BTreeMap::new();
    while let Some(field) = parts.next_field().await.unwrap() {
        let name = field.name().unwrap().to_owned();
        files.insert(name, field.bytes().await.unwrap());
    }
    assert_eq!(files["image"].as_ref(), b"\x89PNG\0\xff");
    assert_eq!(files["mask"].as_ref(), b"mask\0\xff");
    assert_eq!(files["model"], "wire-image");
    f.state.coordinator.tasks.join().await.unwrap();
    let logs = std::fs::read_dir(f.directory.path().join("logs")).unwrap();
    assert!(
        logs.filter_map(Result::ok)
            .filter_map(|e| std::fs::read(e.path()).ok())
            .any(|log| log.windows(raw.len()).any(|w| w == raw.as_ref()))
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codex_direct_images_use_frozen_native_identity_and_stream_events() {
    let mut f = Fixture::new().await;
    output(
        f.call(
            "/v1/images/edits",
            "multipart/form-data; boundary=CaseSensitiveBoundary",
            multipart("gpt-image-2"),
        )
        .await,
    )
    .await;
    let wire = f.wire().await;
    assert_eq!(wire.path, "/images/edits");
    assert_eq!(wire.headers["content-type"], "application/json");
    let value: Value = serde_json::from_slice(&wire.body).unwrap();
    assert_eq!(value["model"], "gpt-image-2");
    assert_eq!(
        value["images"][0]["image_url"],
        "data:image/png;base64,iVBORwD/"
    );
    assert_eq!(value["mask"]["image_url"], "data:image/png;base64,bWFzawD/");
    let response = f
        .call(
            "/v1/images/generations",
            "application/json",
            json!({"model":"gpt-image-2","prompt":"draw","stream":true}).to_string(),
        )
        .await;
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let body = bytes(response).await;
    assert!(
        body.windows(b"image_generation.completed".len())
            .any(|w| w == b"image_generation.completed")
    );
    assert!(!body.windows(6).any(|w| w == b"[DONE]"));
    assert_eq!(f.wire().await.path, "/images/generations");
    f.state.coordinator.tasks.join().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn xai_image_synthesized_stream_matches_source_completion_events() {
    let mut f = Fixture::new().await;
    let response=f.call("/v1/images/generations","application/json",json!({"model":"grok-imagine-image","prompt":"draw","size":"2048x2048","stream":true,"response_format":"url"}).to_string()).await;
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let text = String::from_utf8(bytes(response).await.to_vec()).unwrap();
    assert!(text.starts_with("event: image_generation.completed\ndata: "));
    assert!(text.contains("data:image/webp;base64,aW1hZ2U="));
    assert!(!text.contains("[DONE]"));
    assert!(!text.contains("partial_image"));
    let wire = f.wire().await;
    let payload: Value = serde_json::from_slice(&wire.body).unwrap();
    assert_eq!(payload["aspect_ratio"], "1:1");
    assert_eq!(payload["resolution"], "2k");
    assert!(payload.get("stream").is_none());
    f.state.coordinator.tasks.join().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn video_create_edit_extend_poll_content_are_real_scoped_consumers() {
    let mut f = Fixture::new().await;
    let cases: Value =
        serde_json::from_str(include_str!("fixtures/compat/public_media/requests.json")).unwrap();
    for case in cases.as_array().unwrap() {
        let response = f
            .call(
                case["path"].as_str().unwrap(),
                "application/json",
                case["input"].to_string(),
            )
            .await;
        let out = output(response).await;
        let wire = f.wire().await;
        assert_eq!(wire.path, case["upstream_path"]);
        let sent: Value = serde_json::from_slice(&wire.body).unwrap();
        for (key, value) in case["expected"].as_object().unwrap() {
            assert_eq!(&sent[key], value, "{key}");
        }
        if case["path"] == "/openai/v1/videos" {
            assert_eq!(out["object"], "video");
            assert_eq!(out["seconds"], "9");
            assert_eq!(out["prompt"], "movie");
            assert_eq!(out["size"], "1280x720");
        } else {
            assert_eq!(out["request_id"], "job-1");
        }
    }
    f.state.coordinator.tasks.join().await.unwrap();
    let before = f.attempts();
    let mut other = (*f.state.coordinator.scheduler.credential("xai").unwrap()).clone();
    other.id = "xai-other".into();
    other
        .attributes
        .insert("api_key".into(), "wrong-account-secret".into());
    other
        .attributes
        .insert("base_url".into(), "http://127.0.0.1:9".into());
    f.state
        .coordinator
        .scheduler
        .register(Arc::new(other))
        .unwrap();
    f.state.coordinator.registry.register(
        "xai-other".into(),
        "xai".into(),
        Arc::from([Arc::new(ModelInfo {
            id: "grok-imagine-video".into(),
            ..Default::default()
        })]),
    );
    let out = output(f.get("/v1/videos/job-1").await).await;
    assert_eq!(out["status"], "done");
    assert_eq!(f.wire().await.path, "/videos/job-1");
    let out = output(f.get("/openai/v1/videos/job-1").await).await;
    assert_eq!(out["id"], "job-1");
    assert_eq!(out["status"], "completed");
    assert_eq!(out["seconds"], "9");
    assert_eq!(f.wire().await.path, "/videos/job-1");
    let response = f.get("/openai/v1/videos/job-1/content").await;
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(response.headers()["etag"], "\"movie\"");
    assert!(!response.headers().contains_key("x-do-not-copy"));
    assert_eq!(bytes(response).await.as_ref(), b"\0\0\0\x18ftypmp42\0\xff");
    assert_eq!(f.wire().await.path, "/videos/job-1");
    let cdn = f.cdn.recv().await.unwrap();
    for name in [
        "authorization",
        "cookie",
        "x-api-key",
        "x-goog-api-key",
        "x-credential-only",
    ] {
        assert!(!cdn.contains_key(name), "leaked {name}");
    }
    f.state.coordinator.tasks.join().await.unwrap();
    assert_eq!(
        f.attempts(),
        before,
        "poll/download must not create generation billing attempts"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finite_control_poll_needs_no_price_and_group_change_cannot_bypass_binding() {
    use oxyproxy_api::store::{KeyCreate, KeyPatch};
    let mut f = Fixture::new().await;
    output(
        f.call(
            "/v1/videos",
            "application/json",
            json!({"prompt":"movie"}).to_string(),
        )
        .await,
    )
    .await;
    f.wire().await;
    f.state.coordinator.tasks.join().await.unwrap();
    let store = f.state.coordinator.store.as_ref().unwrap().clone();
    let key = store
        .create_key(
            KeyCreate {
                name: "finite-control".into(),
                key: Some("finite-secret".into()),
                quota_usd: Some("1".into()),
                ..Default::default()
            },
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
    let request = || {
        Request::get("/v1/videos/job-1")
            .header("authorization", "Bearer finite-secret")
            .body(Body::empty())
            .unwrap()
    };
    output(f.app.clone().oneshot(request()).await.unwrap()).await;
    assert_eq!(f.wire().await.path, "/videos/job-1");
    let group = store
        .create_credential_group("empty".into(), vec![])
        .await
        .unwrap();
    store
        .patch_key(
            key.resource.id,
            KeyPatch {
                credential_group_id: Some(Some(group.id)),
                ..Default::default()
            },
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
    let denied = f.app.clone().oneshot(request()).await.unwrap();
    assert!(!denied.status().is_success());
    to_bytes(denied.into_body(), 1 << 20).await.unwrap();
    store
        .patch_key(
            key.resource.id,
            KeyPatch {
                credential_group_id: Some(None),
                ..Default::default()
            },
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
    let mut credential = (*f.state.coordinator.scheduler.credential("xai").unwrap()).clone();
    credential.disabled = true;
    f.state
        .coordinator
        .scheduler
        .register(Arc::new(credential))
        .unwrap();
    let denied = f.app.clone().oneshot(request()).await.unwrap();
    assert!(!denied.status().is_success());
    to_bytes(denied.into_body(), 1 << 20).await.unwrap();
    f.state.coordinator.tasks.join().await.unwrap();
    assert_eq!(f.attempts(), 1);
    assert!(
        f.received.try_recv().is_err(),
        "cached source pin must not bypass current group or disabled policy"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upstream_media_errors_preserve_status_body_and_retry_after() {
    let mut f = Fixture::new().await;
    let response = f
        .call(
            "/v1/images/generations",
            "application/json",
            json!({"model":"wire-image","prompt":"fail-image"}).to_string(),
        )
        .await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()["retry-after"], "7");
    let value: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!(value["error"]["message"], "media quota");
    assert_eq!(value["error"]["type"], "rate_limit_error");
    assert_eq!(f.wire().await.path, "/images/generations");
    f.state.coordinator.tasks.join().await.unwrap();
    assert_eq!(f.attempts(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_image_stream_cancels_real_transport_and_settles_once() {
    use http_body_util::BodyExt;
    let mut f = Fixture::new().await;
    let response = f
        .call(
            "/v1/images/generations",
            "application/json",
            json!({"model":"gpt-image-2","prompt":"cancel-image","stream":true}).to_string(),
        )
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert!(
        first
            .windows(b"partial_image".len())
            .any(|s| s == b"partial_image")
    );
    drop(body);
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        f.state.coordinator.tasks.join(),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), f.cancelled.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.wire().await.path, "/images/generations");
    assert_eq!(f.attempts(), 1);
    assert_eq!(f.state.coordinator.in_flight_snapshot().0, 0);
    let db = rusqlite::Connection::open(f.directory.path().join("ledger.sqlite3")).unwrap();
    let (count, started): (i64, i64) = db
        .query_row(
            "SELECT count(*),sum(billing_status='started') FROM attempts",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((count, started), (1, 0));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn speech_aliases_are_binary_and_never_prepend_keepalive() {
    let mut f = Fixture::new().await;
    for (path, format, mime) in [
        ("/v1/audio/speech", "mp3", "audio/mpeg"),
        ("/v1/tts", "wav", "audio/wav"),
        ("/v1/tts", "pcm", "audio/pcm"),
    ] {
        let response = f
            .call(
                path,
                "application/json",
                json!({"model":"tts-1","input":" hello ","voice":"alloy","response_format":format})
                    .to_string(),
            )
            .await;
        assert_eq!(response.headers()["content-type"], mime);
        assert_eq!(bytes(response).await.as_ref(), b"ID3\0\xffaudio");
        let wire = f.wire().await;
        assert_eq!(wire.path, "/tts");
        let body: Value = serde_json::from_slice(&wire.body).unwrap();
        assert_eq!(body["text"], "hello");
        assert_eq!(body["voice_id"], "ara");
        assert!(body.get("model").is_none(), "xAI TTS wire has no model");
    }
    f.state.coordinator.tasks.join().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn media_validation_uses_route_specific_error_shapes_without_dispatch() {
    let mut f = Fixture::new().await;
    for (path, input, message) in [
        (
            "/v1/images/generations",
            json!({"model":"gpt-image-2"}),
            "Invalid request: prompt is required",
        ),
        (
            "/v1/images/edits",
            json!({"model":"wire-image","prompt":"edit"}),
            "Invalid request: image is required",
        ),
        (
            "/v1/audio/speech",
            json!({"input":"x","response_format":"opus"}),
            "response_format must be mp3, wav, or pcm",
        ),
    ] {
        let response = f.call(path, "application/json", input.to_string()).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let value: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap())
                .unwrap();
        assert_eq!(value["error"]["message"], message);
    }
    let response = f
        .call(
            "/openai/v1/videos",
            "application/json",
            json!({"prompt":"movie","input_reference":{"file_id":"file-test"}}).to_string(),
        )
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let value: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!(value["object"], "video");
    assert_eq!(value["status"], "failed");
    assert_eq!(f.attempts(), 0);
    assert!(f.received.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trusted_cdn_control_strips_explicit_credentials_and_does_not_bill() {
    use oxyproxy_api::core::{
        RequestContext,
        coordinator::{ControlAuthorization, ControlHttpRequest, ControlHttpTarget},
    };
    use tokio_util::sync::CancellationToken;

    let mut f = Fixture::new().await;
    let poll = output(f.get("/v1/videos/job-1").await).await;
    assert_eq!(f.wire().await.path, "/videos/job-1");
    let mut url = url::Url::parse(poll["video"]["url"].as_str().unwrap()).unwrap();
    url.set_username("private-user").unwrap();
    url.set_password(Some("private-password")).unwrap();
    let names = [
        "authorization",
        "proxy-authorization",
        "cookie",
        "x-api-key",
        "x-goog-api-key",
        "x-auth-token",
        "x-credential-only",
    ];
    let mut headers = HeaderMap::new();
    for name in names {
        headers.insert(name, http::HeaderValue::from_static("private-secret"));
    }
    let context = Arc::new(RequestContext {
        requested_model: "grok-imagine-video".into(),
        source_format: "openai-video".into(),
        request_id: uuid::Uuid::new_v4(),
        trace_id: "cdn-control".into(),
        key_id: None,
        scope: Default::default(),
        route: "/openai/v1/videos/job-1/content".into(),
        target_format: "openai-video".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "".into(),
        client_key_hash: None,
        request_capture: None,
    });
    let response = f
        .state
        .coordinator
        .control_http_request(
            ControlHttpRequest {
                method: http::Method::GET,
                target: ControlHttpTarget::Absolute(url),
                headers,
                body: Bytes::new(),
                proxy_override: None,
                pinned_credential: Some("xai".into()),
                authorization: ControlAuthorization::None,
                projection: None,
            },
            context,
            CancellationToken::new(),
            f.state.coordinator.execution_authority(None).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status, StatusCode::PARTIAL_CONTENT);
    to_bytes(response.body, 1 << 20).await.unwrap();
    let sent = f.cdn.recv().await.unwrap();
    for name in names {
        assert!(!sent.contains_key(name), "leaked {name}");
    }
    f.state.coordinator.tasks.join().await.unwrap();
    assert_eq!(f.attempts(), 0);
}
