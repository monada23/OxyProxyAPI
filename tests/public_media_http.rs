use axum::{
    Router,
    body::{Body, to_bytes},
    response::Response,
    routing::any,
};
use bytes::Bytes;
use http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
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
            if value["prompt"]=="hold-image" { std::future::pending::<()>().await; }
            if value["prompt"]=="fail-image" {
                return Response::builder().status(StatusCode::TOO_MANY_REQUESTS).header("content-type","application/json").header("retry-after","7").body(Body::from(r#"{"error":{"message":"media quota","type":"rate_limit_error"}}"#)).unwrap();
            }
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
        let coordinator = Arc::new(Coordinator::new(
            config.clone(),
            scheduler,
            registry,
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
            Arc::new(ProviderExecutor::Xai(Arc::new(XaiProvider::new(
                transport,
                Arc::new(json!({})),
                catalogs.clone(),
                None,
            )))),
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
                "media handler timed out; inflight={:?}",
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
    output(
        f.call(
            "/v1/images/edits",
            "application/json",
            json!({"model":"wire-image","prompt":"edit","image":{"file_id":"file_123"}})
                .to_string(),
        )
        .await,
    )
    .await;
    let wire = f.wire().await;
    let payload: Value = serde_json::from_slice(&wire.body).unwrap();
    assert_eq!(payload["image"]["file_id"], "file_123");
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
#[tokio::test(start_paused = true)]
async fn image_keepalives_are_sent_before_first_byte_when_configured() {
    for (stream, expected) in [
        (false, b"\n".as_slice()),
        (true, b": keep-alive\n\n".as_slice()),
    ] {
        let mut f = Fixture::new().await;
        let config = "api-keys: [client-secret]\nrequests:\n  streaming:\n    keepalive-seconds: 1\n    send-keepalive-before-ft: true\n  nonstream-keepalive-interval: 1\n";
        *f.state.config.write().unwrap() = Arc::new(Config::parse_yaml(config.as_bytes()).unwrap());
        let app = f.app.clone();
        let response = tokio::spawn(async move {
            app.oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/images/generations")
                    .header("authorization", "Bearer client-secret")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"model":"wire-image","prompt":"hold-image","stream":stream})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap()
        });
        let _ = f.wire().await;
        tokio::time::advance(std::time::Duration::from_millis(1001)).await;
        let response = response.await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let chunk = tokio::time::timeout(std::time::Duration::from_secs(1), body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(chunk.as_ref(), expected);
        drop(body);
        f.state.coordinator.tasks.join().await.unwrap();
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn video_create_edit_extend_poll_content_use_bound_credentials() {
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
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn video_poll_uses_bound_source_and_rechecks_disabled_credential() {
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
    let request = || {
        Request::get("/v1/videos/job-1")
            .header("authorization", "Bearer client-secret")
            .body(Body::empty())
            .unwrap()
    };
    output(f.app.clone().oneshot(request()).await.unwrap()).await;
    assert_eq!(f.wire().await.path, "/videos/job-1");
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
    assert!(
        f.received.try_recv().is_err(),
        "cached source pin must not bypass disabled credential policy"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn video_result_routes_publish_metered_usage_but_cdn_download_does_not() {
    use oxyproxy_api::{
        core::usage_publication::{PublishFuture, UsagePublisher},
        plugin::services::UsageRecord,
    };
    use tokio_util::sync::CancellationToken;
    struct Publisher(mpsc::UnboundedSender<UsageRecord>);
    impl UsagePublisher for Publisher {
        fn publish<'a>(&'a self, record: UsageRecord, _: CancellationToken) -> PublishFuture<'a> {
            Box::pin(async move {
                self.0.send(record).unwrap();
            })
        }
    }
    let mut f = Fixture::new().await;
    let (send, mut usage) = mpsc::unbounded_channel();
    f.state
        .coordinator
        .set_usage_publisher(Some(Arc::new(Publisher(send))));
    for path in [
        "/v1/videos/job-1",
        "/openai/v1/videos/job-1",
        "/openai/v1/videos/job-1/content",
    ] {
        let response = f
            .app
            .clone()
            .oneshot(
                Request::get(path)
                    .header("authorization", "Bearer client-secret")
                    .body(Body::from("ignored GET body"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(response.status().is_success());
        bytes(response).await;
        let wire = f.wire().await;
        assert_eq!(wire.path, "/videos/job-1");
        assert_eq!(wire.headers["authorization"], "Bearer upstream-secret");
        f.state.coordinator.tasks.join().await.unwrap();
        let record = usage
            .try_recv()
            .expect("video metadata lookup must publish usage");
        assert_eq!(record.provider, "xai");
        assert_eq!(record.auth_id, "xai");
        assert_eq!(record.api_key, "client-secret");
        assert!(!record.failed);
        assert_eq!(record.detail["media_counts"]["completion_media"], 1);
        assert_eq!(record.detail["media_counts"]["audio_seconds"], 9);
        assert!(
            usage.try_recv().is_err(),
            "CDN control must not publish another record"
        );
    }
    let cdn = f.cdn.recv().await.unwrap();
    assert!(!cdn.contains_key("authorization"));
    assert!(!cdn.contains_key("x-credential-only"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn home_video_results_forward_caller_auth_and_publish_completed_media_usage() {
    use oxyproxy_api::home::{
        HomeClient, HomeConfig,
        lifecycle::HomeRuntime,
        resp::{Connection, Frame},
    };
    use std::time::Duration;
    use tokio::io::AsyncWriteExt;
    use tokio_util::sync::CancellationToken;
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut f = Fixture::new().await;
        let base = f.state.coordinator.scheduler.credential("xai").unwrap().attributes["base_url"].clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut home_config = HomeConfig::new(listener.local_addr().unwrap().to_string());
        home_config.cluster_discovery = false;
        let client = HomeClient::new(home_config, Arc::new(Transport::new(Default::default()).unwrap()));
        let runtime = Arc::new(HomeRuntime::new(client.clone()));
        let (dispatch, mut dispatches) = mpsc::unbounded_channel();
        let (publish, mut published) = mpsc::unbounded_channel();
        f.servers.push(tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let base = base.clone();
                let dispatch = dispatch.clone();
                let publish = publish.clone();
                connections.spawn(async move {
                    let mut connection = Connection::new(socket);
                    while let Ok(frame) = connection.receive().await {
                        let Frame::Array(Some(args)) = frame else { panic!("expected RESP command") };
                        let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                        let body = match args[0].as_ref() {
                            b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                            b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                            b"GET" if args[1] == "config" => Bytes::from_static(b"port: 0\nhome:\n  enabled: true\n"),
                            b"RPOP" => {
                                let request: Value = serde_json::from_slice(&args[1]).unwrap();
                                let selection = format!("video-{}", request["scheduler_context"]["request_id"].as_str().unwrap_or("cdn"));
                                dispatch.send(request).unwrap();
                                Bytes::from(json!({"selection_id":selection,"user_api_key":"home-authoritative-user","model":"grok-imagine-video","provider":"xai","auth_index":"home-xai","concurrency":{"accounted":true,"credential_id":"home-xai","model":"grok-imagine-video"},"auth":{"id":"home-xai","provider":"xai","status":"active","attributes":{"base_url":base,"api_key":"upstream-secret"}}}).to_string())
                            }
                            b"LPUSH" => {
                                if args[1] == "usage" { publish.send(serde_json::from_slice::<Value>(&args[2]).unwrap()).unwrap(); }
                                connection.stream.write_all(b":1\r\n").await.unwrap(); continue;
                            }
                            _ => panic!("unexpected Home command: {args:?}"),
                        };
                        let mut wire = format!("${}\r\n", body.len()).into_bytes();
                        wire.extend_from_slice(&body);
                        wire.extend_from_slice(b"\r\n");
                        if connection.stream.write_all(&wire).await.is_err() { break; }
                    }
                });
            }
        }));
        let config = Arc::new(Config::parse_yaml(b"port: 0\nhome:\n  enabled: true\n").unwrap());
        f.state.coordinator.set_config(config.clone());
        *f.state.config.write().unwrap() = config;
        f.state = Arc::new(PublicState {
            coordinator: f.state.coordinator.clone(), logger: f.state.logger.clone(),
            config: f.state.config.clone(), catalogs: f.state.catalogs.clone(),
            home: Some(runtime.clone()), plugins: f.state.plugins.clone(),
        });
        f.app = routes(f.state.clone());
        let coordinator = f.state.coordinator.clone();
        let releases = runtime.releases.clone();
        let mut ready = runtime.subscribe();
        let cancel = CancellationToken::new();
        let lifetime = tokio::spawn({
            let runtime = runtime.clone();
            let cancel = cancel.clone();
            async move { runtime.run(cancel, move |client, _| {
                coordinator.set_home(client, releases.clone());
                async { Ok(()) }
            }, |_, _| async { Ok(()) }).await }
        });
        while ready.borrow_and_update().is_none() { ready.changed().await.unwrap(); }
        for (index, path) in ["/v1/videos/job-1", "/openai/v1/videos/job-1", "/openai/v1/videos/job-1/content"].into_iter().enumerate() {
            let response = f.app.clone().oneshot(Request::get(path)
                .header("authorization", "Bearer home-client-secret")
                .header("x-original", "preserved")
                .body(Body::empty()).unwrap()).await.unwrap();
            assert!(response.status().is_success());
            bytes(response).await;
            assert_eq!(f.wire().await.path, "/videos/job-1");
            let request = dispatches.recv().await.unwrap();
            assert_eq!(request["headers"]["authorization"], "Bearer home-client-secret");
            assert_eq!(request["headers"]["x-original"], "preserved");
            assert_eq!(request["scheduler_context"]["entry_protocol"], "openai-video");
            assert_eq!(request["pinned_auth_id"].as_str().unwrap_or(""), if index == 0 { "" } else { "home-xai" });
            let record = published.recv().await.unwrap();
            assert_eq!(record["api_key"], "home-authoritative-user");
            assert_eq!(record["auth_id"], "home-xai");
            assert_eq!(record["media_counts"]["completion_media"], 1);
            assert_eq!(record["media_counts"]["audio_seconds"], 9);
            assert_eq!(record["failed"], false);
        }
        let cdn_dispatch = dispatches.recv().await.unwrap();
        assert_eq!(cdn_dispatch["headers"]["authorization"], "Bearer home-client-secret");
        let cdn = f.cdn.recv().await.unwrap();
        assert!(!cdn.contains_key("authorization"));
        assert!(!cdn.contains_key("x-credential-only"));
        f.state.coordinator.tasks.shutdown().await.unwrap();
        assert!(published.try_recv().is_err(), "CDN download must remain unmetered");
        f.state.coordinator.clear_home();
        cancel.cancel();
        lifetime.await.unwrap().unwrap();
        client.close();
    }).await.unwrap();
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
    assert_eq!(f.state.coordinator.in_flight_snapshot().0, 0);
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
            json!({"model":"grok-imagine-image","prompt":"edit"}),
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
        access: Default::default(),
        client_metadata: Default::default(),
        scope: Default::default(),
        route: "/openai/v1/videos/job-1/content".into(),
        target_format: "openai-video".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "".into(),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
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
}
