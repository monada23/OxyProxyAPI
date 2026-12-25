use axum::{
    Json, Router,
    body::{Body, to_bytes},
    response::IntoResponse,
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use http::{Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{AccessIdentity, CredentialSnapshot, RequestContext},
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    logging::{Logger, LoggingConfig, RequestInfo},
    plugin::{CallbackScope, ConfigService, HostServices, NativePlugin, kv::KvService},
    providers::{ProviderExecutor, openai::OpenAiCompatProvider},
    registry::ModelInfo,
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        kv::BoltStore,
        redis_output::RedisOutput,
        usage_output::UsageOutput,
        usage_publication::UsagePublication,
    },
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    process::Command,
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

fn install(root: &Path) {
    let plugins = root.join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    let reply = json!({"id":"fixture","object":"chat.completion","model":"outer",
        "choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}});
    let first = json!({"id":"fixture","object":"chat.completion.chunk","model":"outer",
        "choices":[{"index":0,"delta":{"content":"hello"}}]});
    let last = json!({"id":"fixture","object":"chat.completion.chunk","model":"outer",
        "choices":[{"index":0,"delta":{},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}});
    let mut source = String::new();
    for (name, value) in [
        ("EXECUTION_PAYLOAD", STANDARD.encode(reply.to_string())),
        ("FIRST_PAYLOAD", STANDARD.encode(format!("data: {first}\n\n"))),
        ("STREAM_PAYLOAD", STANDARD.encode(format!("data: {last}\n\ndata: [DONE]\n\n"))),
        ("CHILD_PAYLOAD", STANDARD.encode(json!({"model":"inner","messages":[{"role":"user","content":"success"}]}).to_string())),
        ("CHILD_FAILURE_PAYLOAD", STANDARD.encode(json!({"model":"inner","messages":[{"role":"user","content":"failure"}]}).to_string())),
        ("CHILD_STREAM_PAYLOAD", STANDARD.encode(json!({"model":"inner","stream":true,"messages":[{"role":"user","content":"success"}]}).to_string())),
        ("CHILD_STREAM_FAILURE_PAYLOAD", STANDARD.encode(json!({"model":"inner","stream":true,"messages":[{"role":"user","content":"failure"}]}).to_string())),
        ("REGISTRATION", json!({"ok":true,"result":{"schema_version":11,
            "metadata":{"Name":"low","Version":"1.0.0","Author":"fixture","GitHubRepository":"https://example.invalid/fixture"},
            "capabilities":{"executor":true,"executor_model_scope":"static","executor_input_formats":["openai"],
                "executor_output_formats":["openai"],"model_provider":true,"model_router":true,
                "usage_plugin":true,"request_lifecycle_plugin":true}}}).to_string()),
    ] {
        source.push_str(&format!("#define {name} {}\n", serde_json::to_string(&value).unwrap()));
    }
    source.push_str(include_str!("fixtures/plugin/direct_usage.c"));
    let path = root.join("direct_usage.c");
    std::fs::write(&path, &source).unwrap();
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC", "-pthread"][..]
        } else {
            &["-shared", "-fPIC", "-pthread"][..]
        })
        .arg(path)
        .arg("-o")
        .arg(plugins.join(format!("low-v1.0.0.{}", std::env::consts::DLL_EXTENSION)))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn rpc(native: &NativePlugin, method: &str, input: Value) -> Value {
    native
        .rpc(CancellationToken::new(), method, &input)
        .await
        .unwrap()
}

async fn host_rpc(
    native: &NativePlugin,
    scope: &CallbackScope,
    method: &str,
    mut input: Value,
) -> Value {
    input["host_method"] = json!(method);
    native
        .rpc_with_scope(scope, "fixture.host_call", &input)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_service_wire_normalization_and_stream_lifetimes_match_pinned_cpa() {
    use axum::extract::Path as RoutePath;
    use bytes::Bytes;
    use futures_util::StreamExt;

    let root = tempfile::tempdir().unwrap();
    let library = root
        .path()
        .join(format!("host.{}", std::env::consts::DLL_EXTENSION));
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/plugin/native.c")
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let started = [CancellationToken::new(), CancellationToken::new()];
    let closed = [CancellationToken::new(), CancellationToken::new()];
    let upstream_started = started.clone();
    let upstream_closed = closed.clone();
    let upstream = Router::new()
        .route("/empty", get(|| async { StatusCode::NO_CONTENT }))
        .route(
            "/capture-redirect/{kind}",
            post(|RoutePath(kind): RoutePath<String>| async move {
                (
                    StatusCode::TEMPORARY_REDIRECT,
                    [("location", format!("/capture/{kind}?visible=yes&api_key=capture-query-secret"))],
                )
            }),
        )
        .route(
            "/capture/{kind}",
            post(|request: Request<Body>| async move {
                assert_eq!(request.method(), http::Method::POST);
                assert_eq!(
                    request.uri().query(),
                    Some("visible=yes&api_key=capture-query-secret")
                );
                assert_eq!(request.headers()["x-capture-request"], "native-request");
                assert_eq!(
                    request.headers()["authorization"],
                    "Bearer capture-header-secret"
                );
                assert_eq!(
                    to_bytes(request.into_body(), usize::MAX).await.unwrap(),
                    b"native request body"[..]
                );
                (
                    StatusCode::ACCEPTED,
                    [("x-capture-response", "native-response")],
                    Body::from_stream(futures_util::stream::iter([
                        Ok::<_, std::io::Error>(Bytes::from_static(b" first ")),
                        Ok(Bytes::from_static(b" second\n")),
                        Ok(Bytes::from_static(b"\tthird ")),
                    ])),
                )
            }),
        )
        .route(
            "/pending/{id}",
            get(move |RoutePath(id): RoutePath<usize>| {
                let started = upstream_started[id].clone();
                let closed = upstream_closed[id].clone().drop_guard();
                async move {
                    Body::from_stream(
                        futures_util::stream::once(async {
                            Ok::<_, std::io::Error>(Bytes::from_static(b"ready"))
                        })
                        .chain(futures_util::stream::once(async move {
                            let _closed = closed;
                            started.cancel();
                            futures_util::future::pending::<Result<Bytes, std::io::Error>>().await
                        })),
                    )
                }
            }),
        )
        .route(
            "/chat/completions",
            post(|Json(body): Json<Value>| async move {
                if body["stream"] == true {
                    return (
                        [("content-type", "text/event-stream")],
                        format!(
                            "data: {}\n\ndata: [DONE]\n\n",
                            json!({
                                "id":"inner", "object":"chat.completion.chunk", "model":"inner",
                                "choices":[{"index":0,"delta":{"content":"inner"},"finish_reason":"stop"}],
                                "usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}
                            })
                        ),
                    )
                        .into_response();
                }
                Json(json!({"id":"inner","object":"chat.completion","model":"inner",
                    "choices":[{"index":0,"message":{"role":"assistant","content":"inner"},"finish_reason":"stop"}],
                    "usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}))
                    .into_response()
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, upstream)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    let auth_dir = root.path().join("auth");
    let config_path = root.path().join("config.yaml");
    let bytes = serde_json::to_vec(
        &json!({"port":8317,"auth-dir":auth_dir,"proxy-url":"direct",
        "request-retry":0,"remote-management":{"disable-control-panel":true}}),
    )
    .unwrap();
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
            log_directory: Some(root.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    app.coordinator.register_executor(
        "compatible".into(),
        Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
            "compatible".into(),
            app.transport.clone(),
            None,
            Arc::new(json!({})),
            app.catalogs.clone(),
            None,
        ))),
    );
    app.registry.register(
        "inner-auth".into(),
        "compatible".into(),
        Arc::from([Arc::new(ModelInfo {
            id: "inner".into(),
            ..Default::default()
        })]),
    );
    app.scheduler
        .register(Arc::new(CredentialSnapshot {
            id: "inner-auth".into(),
            auth_index: "inner-index".into(),
            provider: "compatible".into(),
            status: "active".into(),
            models: Arc::from([Arc::from("inner")]),
            capacity: 1,
            attributes: BTreeMap::from([
                ("api_key".into(), "upstream-key".into()),
                ("base_url".into(), base.clone()),
                ("proxy_url".into(), "direct".into()),
            ]),
            ..Default::default()
        }))
        .unwrap();
    let services = HostServices::new(
        app.credentials.clone(),
        app.registry.clone(),
        app.catalogs.clone(),
        app.scheduler.clone(),
        KvService::Local(Arc::new(
            BoltStore::open(&root.path().join("host-kv.db")).unwrap(),
        )),
        ConfigService::new(
            Arc::new(app.config.read().unwrap().value.clone()),
            app.authority.clone().unwrap(),
        ),
        app.coordinator.clone(),
        app.transport.clone(),
        tokio::runtime::Handle::current(),
    );
    let (native, _bridge) = services.load_plugin("host-contract", &library).unwrap();
    let scoped = native.open_callback(CancellationToken::new()).unwrap();
    let request_context = Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "host-contract".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: oxyproxy_api::core::ScopeSnapshot {
            providers: Some(Arc::new(HashSet::from([Arc::from("other")]))),
            credentials: None,
        },
        requested_model: "outer".into(),
        route: "/v1/chat/completions".into(),
        source_format: "openai".into(),
        target_format: "openai".into(),
        session_id: Some("original-session".into()),
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "original-caller".into(),
        client_key_hash: None,
        plugin_nested_execution: None,
        request_capture: None,
        http_log: None,
        antigravity_credits: false,
    });
    scoped.bind_request(request_context.clone()).unwrap();
    for name in [" one.json ", "two.json"] {
        let saved = host_rpc(
            &native,
            &scoped,
            "host.auth.save",
            json!({
                "name":name,"json":{"type":"claude","access_token":"fixture"}
            }),
        )
        .await;
        assert_eq!(saved["name"], name.trim());
        assert_eq!(
            saved["path"],
            app.credentials
                .as_ref()
                .unwrap()
                .directory()
                .join(name.trim())
                .to_string_lossy()
                .as_ref()
        );
    }
    let files = host_rpc(&native, &scoped, "host.auth.list", json!({})).await;
    let files = files["files"].as_array().unwrap();
    assert_eq!(
        files
            .iter()
            .map(|entry| entry["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["one.json", "two.json"]
    );
    let second_index = files[1]["auth_index"].as_str().unwrap();
    let physical = host_rpc(
        &native,
        &scoped,
        "host.auth.get",
        json!({"auth_index":format!(" {second_index} ")}),
    )
    .await;
    assert_eq!(physical["name"], "two.json");
    assert_eq!(physical["json"]["access_token"], "fixture");
    let models = host_rpc(
        &native,
        &scoped,
        "host.auth.models",
        json!({"auth_index":second_index}),
    )
    .await;
    assert_eq!(models["credentials"][0]["auth_index"], second_index);
    assert_eq!(models["credentials"][0]["models"], json!([]));
    let all_models = host_rpc(&native, &scoped, "host.auth.models", json!({})).await;
    assert!(all_models["credentials"].as_array().unwrap().len() >= 2);
    let reset = host_rpc(
        &native,
        &scoped,
        "host.routing.reset_cooldown",
        json!({"auth_index":"inner-index"}),
    )
    .await;
    assert_eq!(
        reset,
        json!({"auth_index":"inner-index","models":["inner"]})
    );
    let fallback_dir = root.path().join("bootstrap-auth");
    std::fs::create_dir(&fallback_dir).unwrap();
    let fallback_path = fallback_dir.join("fallback.json");
    std::fs::write(
        &fallback_path,
        json!({
            "type":"claude", "email":" fallback@example.test ",
            "project_id":" project ", "priority":"7", "note":" note ",
            "base_url":" https://example.test ", "websockets":"TRUE", "disabled":"1"
        })
        .to_string(),
    )
    .unwrap();
    let bootstrap = HostServices::bootstrap(
        Arc::new(json!({"auth-dir":fallback_dir})),
        app.transport.clone(),
    )
    .unwrap();
    let (bootstrap_native, _bridge) = bootstrap.load_plugin("bootstrap", &library).unwrap();
    let bootstrap_scope = bootstrap_native
        .open_callback(CancellationToken::new())
        .unwrap();
    let fallback = host_rpc(
        &bootstrap_native,
        &bootstrap_scope,
        "host.auth.list",
        json!({}),
    )
    .await;
    let fallback = &fallback["files"][0];
    assert_eq!(fallback["name"], "fallback.json");
    assert_eq!(fallback["source"], "file");
    assert_eq!(fallback["path"], fallback_path.to_string_lossy().as_ref());
    assert_eq!(fallback["type"], "claude");
    assert_eq!(fallback["provider"], "claude");
    assert_eq!(fallback["email"], "fallback@example.test");
    assert_eq!(fallback["project_id"], "project");
    assert_eq!(fallback["priority"], 7);
    assert_eq!(fallback["note"], "note");
    assert_eq!(fallback["base_url"], "https://example.test");
    assert_eq!(fallback["websockets"], true);
    assert_eq!(fallback["disabled"], true);
    assert_eq!(fallback["status"], "disabled");
    assert!(fallback["size"].as_u64().unwrap() > 0);
    assert!(fallback["modtime"].is_string());
    std::fs::write(
        &fallback_path,
        json!({"priority":0,"websockets":"0","disabled":"FALSE"}).to_string(),
    )
    .unwrap();
    let fallback = host_rpc(
        &bootstrap_native,
        &bootstrap_scope,
        "host.auth.list",
        json!({}),
    )
    .await;
    let fallback = &fallback["files"][0];
    assert!(fallback.get("priority").is_none());
    assert!(fallback.get("websockets").is_none());
    assert!(fallback.get("disabled").is_none());
    assert_eq!(fallback["status"], "active");
    bootstrap_native.shutdown();
    let invalid_weight: Result<Value, _> = native
        .rpc_with_scope(
            &scoped,
            "fixture.host_call",
            &json!({
                "host_method":"host.auth.save",
                "name":"invalid-weight.json",
                "json":{"type":"claude","weight":1_000_001}
            }),
        )
        .await;
    assert!(invalid_weight.is_err());
    let affinity = host_rpc(
        &native,
        &scoped,
        "host.affinity.lookup",
        json!({
            "provider":" claude ","model":" inner ","session_id":" another-session "
        }),
    )
    .await;
    assert!(matches!(
        affinity["status"].as_str(),
        Some("unbound" | "unsupported")
    ));
    assert_eq!(
        host_rpc(
            &native,
            &scoped,
            "host.log",
            json!({"level":null,"message":null,"fields":null}),
        )
        .await,
        json!({})
    );

    let logger = Logger::new(LoggingConfig {
        request_log: true,
        commercial_mode: false,
        error_logs_max_files: 10,
        logs_max_total_size_mb: 10,
        directory: root.path().join("capture-logs"),
        version: "test".into(),
    });
    for method in ["host.http.do", "host.http.do_stream"] {
        let capture = logger
            .begin(RequestInfo::new(
                "/v1/chat/completions".into(),
                "POST".into(),
                http::HeaderMap::new(),
                uuid::Uuid::new_v4().to_string(),
            ))
            .unwrap()
            .unwrap();
        let callback = native.open_callback(CancellationToken::new()).unwrap();
        callback
            .bind_request(Arc::new(RequestContext {
                request_capture: Some(capture.clone()),
                ..(*request_context).clone()
            }))
            .unwrap();
        let kind = if method == "host.http.do" {
            "buffered"
        } else {
            "streamed"
        };
        let response = host_rpc(
            &native,
            &callback,
            method,
            json!({
                "method":"POST", "url":format!("{base}/capture-redirect/{kind}"),
                "headers":{"X-Capture-Request":["native-request"],"Authorization":["Bearer capture-header-secret"]},
                "body":STANDARD.encode(b"native request body")
            }),
        )
        .await;
        let mut received = Vec::new();
        if method == "host.http.do" {
            assert_eq!(response["StatusCode"], 202);
            assert_eq!(
                response["Headers"]["X-Capture-Response"],
                json!(["native-response"])
            );
            received = STANDARD.decode(response["Body"].as_str().unwrap()).unwrap();
        } else {
            assert_eq!(response["status_code"], 202);
            assert_eq!(
                response["headers"]["X-Capture-Response"],
                json!(["native-response"])
            );
            loop {
                let chunk = host_rpc(
                    &native,
                    &callback,
                    "host.http.stream_read",
                    json!({"stream_id":response["stream_id"]}),
                )
                .await;
                if chunk["done"] == true {
                    assert_eq!(chunk, json!({"done":true}));
                    break;
                }
                received.extend(STANDARD.decode(chunk["payload"].as_str().unwrap()).unwrap());
            }
            assert!(
                native
                    .rpc_with_scope::<Value>(
                        &callback,
                        "fixture.host_call",
                        &json!({"host_method":"host.http.stream_read","stream_id":response["stream_id"]}),
                    )
                    .await
                    .is_err()
            );
        }
        assert_eq!(received, b" first  second\n\tthird ");
        let path = logger.finish(&capture).await.unwrap().unwrap();
        let log = std::fs::read_to_string(path).unwrap();
        assert_eq!(log.matches("=== API REQUEST ").count(), 1);
        assert_eq!(log.matches("=== API RESPONSE ").count(), 1);
        assert!(log.contains(&format!(
            "Upstream URL: {base}/capture/{kind}?visible=yes&api_key="
        )));
        assert!(log.contains("HTTP Method: POST\n"));
        assert!(log.contains("X-Capture-Request: native-request\n"));
        assert_eq!(log.matches("native request body").count(), 1);
        assert!(log.contains("Status: 202\n"));
        assert!(log.contains("X-Capture-Response: native-response\n"));
        assert_eq!(log.matches(" first  second\n\tthird ").count(), 1);
        assert!(!log.contains("capture-query-secret"));
        assert!(!log.contains("capture-header-secret"));
        assert!(!log.contains("\nAuth:"));
    }
    for failure in ["transport", "body"] {
        for method in ["host.http.do", "host.http.do_stream"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/failure", listener.local_addr().unwrap());
            let upstream = if failure == "body" {
                Some(tokio::spawn(async move {
                    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut socket = BufReader::new(socket);
                    let mut line = String::new();
                    loop {
                        line.clear();
                        assert!(socket.read_line(&mut line).await.unwrap() > 0);
                        if line == "\r\n" {
                            break;
                        }
                    }
                    socket
                        .get_mut()
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nX-Capture-Response: partial\r\nConnection: close\r\n\r\npartial-response")
                        .await
                        .unwrap();
                    socket.get_mut().shutdown().await.unwrap();
                }))
            } else {
                drop(listener);
                None
            };
            let capture = logger
                .begin(RequestInfo::new(
                    "/v1/chat/completions".into(),
                    "POST".into(),
                    http::HeaderMap::new(),
                    uuid::Uuid::new_v4().to_string(),
                ))
                .unwrap()
                .unwrap();
            let callback = native.open_callback(CancellationToken::new()).unwrap();
            callback
                .bind_request(Arc::new(RequestContext {
                    request_capture: Some(capture.clone()),
                    ..(*request_context).clone()
                }))
                .unwrap();
            let response = native
                .rpc_with_scope::<Value>(
                    &callback,
                    "fixture.host_call",
                    &json!({
                        "host_method":method, "url":url,
                    }),
                )
                .await;
            if failure == "body" && method == "host.http.do_stream" {
                let response = response.unwrap();
                assert_eq!(response["status_code"], 200);
                let mut received = Vec::new();
                loop {
                    let chunk = host_rpc(
                        &native,
                        &callback,
                        "host.http.stream_read",
                        json!({"stream_id":response["stream_id"]}),
                    )
                    .await;
                    if chunk["done"] == true {
                        assert!(!chunk["error"].as_str().unwrap().is_empty());
                        break;
                    }
                    received.extend(STANDARD.decode(chunk["payload"].as_str().unwrap()).unwrap());
                }
                assert_eq!(received, b"partial-response");
            } else {
                assert!(response.is_err());
            }
            if let Some(upstream) = upstream {
                upstream.await.unwrap();
            }
            let path = logger.finish(&capture).await.unwrap().unwrap();
            let log = std::fs::read_to_string(path).unwrap();
            assert_eq!(log.matches("=== API REQUEST ").count(), 1);
            assert_eq!(
                log.matches("=== API RESPONSE ").count(),
                usize::from(failure == "body")
            );
            assert_eq!(log.matches("Error: ").count(), 1);
            assert!(log.contains(&format!("Upstream URL: {url}\n")));
            if failure == "body" {
                assert!(log.contains("Status: 200\n"));
                assert!(log.contains("X-Capture-Response: partial\n"));
                assert_eq!(log.matches("partial-response").count(), 1);
            }
        }
    }
    let reading = native.open_callback(CancellationToken::new()).unwrap();
    for method in ["host.http.do", "host.http.do_stream"] {
        let response = host_rpc(
            &native,
            &reading,
            method,
            json!({
                "operation_id":null,"url":"http://unused.invalid/", "request":{
                    "Method":null,"URL":format!("{base}/empty"),"Headers":null,"Body":null
                },"wire_profile":{"http1_only":null,"disable_auto_compression":null,"header_profile":null}
            }),
        )
        .await;
        if method == "host.http.do" {
            assert_eq!(response["StatusCode"], 204);
            assert_eq!(response["Body"], "");
        } else {
            assert_eq!(response["status_code"], 204);
            assert_eq!(
                host_rpc(
                    &native,
                    &reading,
                    "host.http.stream_read",
                    json!({"stream_id":response["stream_id"]}),
                )
                .await,
                json!({"done":true})
            );
        }
    }
    for (id, explicit) in [true].into_iter().enumerate() {
        let cancel = CancellationToken::new();
        let opening = native.open_callback(cancel.clone()).unwrap();
        let capture = logger
            .begin(RequestInfo::new(
                "/v1/chat/completions".into(),
                "POST".into(),
                http::HeaderMap::new(),
                uuid::Uuid::new_v4().to_string(),
            ))
            .unwrap()
            .unwrap();
        opening
            .bind_request(Arc::new(RequestContext {
                request_capture: Some(capture.clone()),
                ..(*request_context).clone()
            }))
            .unwrap();
        let operation = if explicit {
            host_rpc(&native, &opening, "host.http.operation_open", json!({})).await["operation_id"]
                .clone()
        } else {
            Value::Null
        };
        let response = host_rpc(
            &native,
            &opening,
            "host.http.do_stream",
            json!({"operation_id":operation,"url":format!("{base}/pending/{id}")}),
        )
        .await;
        assert_eq!(response["status_code"], 200);
        let stream_id = response["stream_id"].clone();
        assert_eq!(
            host_rpc(
                &native,
                &opening,
                "host.http.stream_read",
                json!({"stream_id":stream_id}),
            )
            .await["payload"],
            STANDARD.encode("ready")
        );
        if explicit {
            host_rpc(
                &native,
                &opening,
                "host.http.cancel",
                json!({"operation_id":operation}),
            )
            .await;
        } else {
            cancel.cancel();
        }
        assert!(
            native
                .rpc_with_scope::<Value>(
                    &opening,
                    "fixture.host_call",
                    &json!({"host_method":"host.http.stream_read","stream_id":stream_id}),
                )
                .await
                .is_err()
        );
        let path = logger.finish(&capture).await.unwrap().unwrap();
        let log = std::fs::read_to_string(path).unwrap();
        assert_eq!(log.matches("=== API REQUEST ").count(), 1);
        assert_eq!(log.matches("=== API RESPONSE ").count(), 1);
        assert_eq!(log.matches("ready").count(), 1);
        assert!(!log.contains("Error: "));
    }
    native.shutdown();
    stop.cancel();
    server.await.unwrap();
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_plugin_usage_preserves_scoped_execution_and_usage_contracts() {
    let root = tempfile::tempdir().unwrap();
    install(root.path());
    let config_path = root.path().join("config.yaml");
    let auth_dir = root.path().join("auth");
    let bytes = serde_json::to_vec(&json!({
        "port":8317,"auth-dir":auth_dir,"proxy-url":"direct",
        "request-retry":0,"remote-management":{"disable-control-panel":true},
        "usage-statistics-enabled":true
    }))
    .unwrap();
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
            log_directory: Some(root.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    app.coordinator.register_executor(
        "compatible".into(),
        Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
            "compatible".into(),
            app.transport.clone(),
            None,
            Arc::new(json!({})),
            app.catalogs.clone(),
            None,
        ))),
    );
    let redis = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    redis.set_enabled(true);
    let usage = Arc::new(UsagePublication::new(
        redis,
        app.config.clone(),
        app.plugins.clone(),
    ));
    app.coordinator.set_usage_publisher(Some(usage));
    let library = root
        .path()
        .join(format!("direct.{}", std::env::consts::DLL_EXTENSION));
    let child = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC", "-pthread"][..]
        } else {
            &["-shared", "-fPIC", "-pthread"][..]
        })
        .arg(root.path().join("direct_usage.c"))
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let services = HostServices::new(
        app.credentials.clone(),
        app.registry.clone(),
        app.catalogs.clone(),
        app.scheduler.clone(),
        KvService::Local(Arc::new(
            BoltStore::open(&root.path().join("host-kv.db")).unwrap(),
        )),
        ConfigService::new(
            Arc::new(app.config.read().unwrap().value.clone()),
            app.authority.clone().unwrap(),
        ),
        app.coordinator.clone(),
        app.transport.clone(),
        tokio::runtime::Handle::current(),
    );
    let (native, bridge) = services.load_plugin("direct", &library).unwrap();
    let _ = bridge;
    let request = Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "direct".into(),
        access: AccessIdentity {
            principal: "downstream-key".into(),
            ..Default::default()
        },
        client_metadata: Default::default(),
        scope: Default::default(),
        requested_model: "outer".into(),
        route: "/v1/chat/completions".into(),
        source_format: "openai".into(),
        target_format: "openai".into(),
        session_id: Some("outer-session".into()),
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "outer".into(),
        client_key_hash: None,
        plugin_nested_execution: None,
        request_capture: None,
        http_log: None,
        antigravity_credits: false,
    });
    let scoped = native.open_callback(CancellationToken::new()).unwrap();
    scoped.bind_request(request).unwrap();
    let result = rpc(&native, "fixture.configure", json!({"mode":"direct"})).await;
    assert_eq!(result, json!({}));
    native.shutdown();
    app.shutdown().await.unwrap();
}
