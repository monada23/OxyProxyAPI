use super::*;
use crate::{
    config::Config,
    home::{
        HomeClient, HomeConfig,
        release::ReleaseFlusher,
        resp::{Connection, Frame},
    },
    plugin::{NativePlugin, stream::StreamBridge},
    registry::ModelRegistry,
    runtime::RuntimeTasks,
    scheduler::Scheduler,
    transport::Transport,
};
use futures_util::StreamExt;
use http::{HeaderMap, Method};
use std::{process::Command, sync::Mutex, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::TcpListener,
    sync::{Notify, mpsc},
};

#[test]
fn home_errors_fallbacks_and_malformed_grants() {
    for (kind, status) in [
        ("no_credentials", 401),
        ("invalid_credential", 401),
        ("model_forbidden", 403),
        ("model_not_found", 404),
        ("user_credits_insufficient", 402),
        ("user_period_limit_exceeded", 429),
        ("local_executor_unavailable", 503),
        ("unknown", 502),
    ] {
        let error = decode(json!({"error":{"type":kind,"message":"denied"}})).unwrap_err();
        assert_eq!(error.status.as_u16(), status);
        assert_eq!(error.message.as_ref(), "denied");
    }
    assert!(decode(json!({"kind":"credential"})).unwrap().is_none());
    assert!(
        decode(json!({"error":{"type":"error","message":"unsupported type"}}))
            .unwrap()
            .is_none()
    );
    assert!(decode(json!({"kind":"local-plugin","plugin":"p"})).is_err());
    assert!(decode(json!({"kind":3})).is_err());
}

fn context() -> RequestContext {
    RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("trace"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: Default::default(),
        requested_model: Arc::from("acp/model(high)"),
        route: Arc::from("/v1/chat/completions"),
        source_format: Arc::from("openai"),
        target_format: Arc::from("openai"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from("caller"),
        client_key_hash: None,
        request_capture: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
    }
}

fn request() -> ExecutionRequest {
    ExecutionRequest {
        model: Arc::from("acp/model(high)"),
        payload: Bytes::from_static(br#"{"model":"acp/model(high)","messages":[]}"#),
        original_payload: Bytes::from_static(
            br#"{"model":"acp/model(high)","request":{"model":"acp/model(high)"}}"#,
        ),
        source_format: Arc::from("openai"),
        response_format: Arc::from("openai"),
        stream: false,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/chat/completions"),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn home_grant_executes_without_credentials_and_fences_snapshots() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("local.c");
    std::fs::write(&source, r#"
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
typedef struct{void*ptr;size_t len;} buffer;
typedef struct{uint32_t abi_version;void*ctx;int(*call)(void*,const char*,const uint8_t*,size_t,buffer*);void(*free_buffer)(void*,size_t);} host_api;
typedef struct{uint32_t abi_version;int(*call)(const char*,const uint8_t*,size_t,buffer*);void(*free_buffer)(void*,size_t);void(*shutdown)(void);} plugin_api;
static const host_api*host;
static int reply(buffer*out,const char*s){out->len=strlen(s);out->ptr=malloc(out->len);memcpy(out->ptr,s,out->len);return 0;}
static void release(void*p,size_t n){(void)n;free(p);}static void stop(void){}
static const char*error_detail(const char*r){
if(strstr(r,"authentication_required"))return "{\"code\":\"authentication_required\",\"message\":\"login required\",\"http_status\":401}";
if(strstr(r,"plugin_quiesced"))return "{\"code\":\"plugin_quiesced\",\"message\":\"quiesced\",\"http_status\":503}";
return "{\"code\":\"request_scoped\",\"message\":\"upstream busy\",\"http_status\":429,\"retry_after_seconds\":7}";}
static int call(const char*m,const uint8_t*r,size_t n,buffer*out){
if(!strcmp(m,"plugin.register"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"local\",\"version\":\"1.0.0\",\"author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"executor\":true,\"executor_model_scope\":\"both\",\"executor_input_formats\":[\"openai\"],\"executor_output_formats\":[\"openai\"]}}}");
if(!strcmp(m,"executor.execute")||!strcmp(m,"executor.count_tokens")||!strcmp(m,"executor.execute_stream")){
char*input=malloc(n+1);memcpy(input,r,n);input[n]=0;
if(strstr(input,"home_test_error")){char wire[512];snprintf(wire,sizeof(wire),"{\"ok\":false,\"error\":%s}",error_detail(input));free(input);return reply(out,wire);}
if(strstr(input,"home_test_chunk_error")){const char*id=strstr(input,"\"stream_id\":\"");if(!id){free(input);return 1;}char wire[512];snprintf(wire,sizeof(wire),"{\"stream_id\":\"%.36s\",\"error_detail\":%s}",id+strlen("\"stream_id\":\""),error_detail(input));buffer b={0};int rc=host->call(host->ctx,"host.stream.close",(const uint8_t*)wire,strlen(wire),&b);if(b.ptr)host->free_buffer(b.ptr,b.len);free(input);if(rc)return rc;return reply(out,"{\"ok\":true,\"result\":{}}");}
free(input);}
if(!strcmp(m,"executor.execute")||!strcmp(m,"executor.count_tokens")){buffer b={0};int rc=host->call(host->ctx,"host.log",r,n,&b);if(b.ptr)host->free_buffer(b.ptr,b.len);if(rc)return rc;return reply(out,"{\"ok\":true,\"result\":{\"Payload\":\"e30=\"}}");}
return reply(out,"{\"ok\":true,\"result\":{}}");}
int cliproxy_plugin_init(const host_api*h,plugin_api*p){host=h;*p=(plugin_api){1,call,release,stop};return 0;}
"#).unwrap();
    let library = directory
        .path()
        .join(format!("local.{}", std::env::consts::DLL_EXTENSION));
    let compiled = Command::new("cc")
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg(&source)
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        compiled.status.success(),
        "{}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    let (events, mut received) = mpsc::unbounded_channel();
    let bridge = StreamBridge::new(
        tokio::runtime::Handle::current(),
        Arc::new(move |_, _, raw| {
            events
                .send(serde_json::from_slice::<Value>(raw).unwrap())
                .unwrap();
            Ok(br#"{"ok":true,"result":null}"#.to_vec())
        }),
    );
    let native = NativePlugin::load("local", library, bridge.dispatcher()).unwrap();
    let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
        .await
        .unwrap();
    let tasks = Arc::new(RuntimeTasks::default());
    let coordinator = Coordinator::new(
        Arc::new(Config::parse_yaml(b"home:\n  enabled: true\n").unwrap()),
        Arc::new(Scheduler::default()),
        Arc::new(ModelRegistry::default()),
        tasks.clone(),
    );
    coordinator.set_plugins(Arc::from([adapter.clone()]));
    coordinator.register_plugin_executor(
        Arc::from("local"),
        adapter.clone(),
        bridge,
        Arc::new(crate::registry::catalog::Catalogs::embedded().unwrap()),
        Arc::from([]),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut settings = HomeConfig::new(listener.local_addr().unwrap().to_string());
    settings.cluster_discovery = false;
    let client = HomeClient::new(
        settings,
        Arc::new(Transport::new(Default::default()).unwrap()),
    );
    let reply = Arc::new(Mutex::new(
        json!({"kind":"local-plugin","plugin":"local","version":"1.0.0","config_digest":crate::plugin::config_digest::digest(b"{}").unwrap(),"model":"model","principal":"home-user","access_provider":"config-api-key"}),
    ));
    let replies = reply.clone();
    let stop = CancellationToken::new();
    let peer_stop = stop.clone();
    let (queries, mut query_rx) = mpsc::unbounded_channel();
    let peer = tokio::spawn(async move {
        let mut jobs = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! {_ = peer_stop.cancelled()=>break, socket=listener.accept()=>socket.unwrap().0};
            let reply = replies.clone();
            let queries = queries.clone();
            jobs.spawn(async move {
                let mut connection = Connection::new(socket);
                while let Ok(Frame::Array(Some(args))) = connection.receive().await {
                    let args: Vec<_> = args
                        .into_iter()
                        .map(|arg| arg.bytes().unwrap().unwrap())
                        .collect();
                    let payload = match args[0].as_ref() {
                        b"PING" => {
                            connection.stream.write_all(b"+PONG\r\n").await.unwrap();
                            continue;
                        }
                        b"SUBSCRIBE" => {
                            connection
                                .stream
                                .write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n")
                                .await
                                .unwrap();
                            continue;
                        }
                        b"GET" if args[1] == "config" => {
                            Bytes::from_static(b"home:\n  enabled: true\n")
                        }
                        b"GET" => {
                            queries
                                .send(serde_json::from_slice::<Value>(&args[1]).unwrap())
                                .unwrap();
                            Bytes::from(reply.lock().unwrap().to_string())
                        }
                        _ => panic!("unexpected Home command: {args:?}"),
                    };
                    let mut wire = format!("${}\r\n", payload.len()).into_bytes();
                    wire.extend_from_slice(&payload);
                    wire.extend_from_slice(b"\r\n");
                    connection.stream.write_all(&wire).await.unwrap();
                }
            });
        }
        jobs.abort_all();
    });
    let ready = Arc::new(Notify::new());
    let signal = ready.clone();
    let subscriber = client.clone();
    let subscription_cancel = CancellationToken::new();
    let cancellation = subscription_cancel.clone();
    let subscription = tokio::spawn(async move {
        subscriber
            .run_subscription(
                cancellation,
                |_| async { Ok(()) },
                move || signal.notify_one(),
            )
            .await
    });
    ready.notified().await;
    let releases = ReleaseFlusher::new(
        client.clone(),
        Duration::from_millis(100),
        Duration::from_secs(1),
    );
    coordinator.set_home(client, releases);
    let home = coordinator.home.read().unwrap().clone().unwrap();
    let mut req = request();
    let mut ctx = context();
    let headers = BTreeMap::from([("authorization".into(), "Bearer original".into())]);
    let query = BTreeMap::from([("key".into(), "original".into())]);
    let (owner, executor, _) = coordinator
        .authorize_home_local_executor(
            &mut req,
            &mut ctx,
            &home,
            Some(&headers),
            Some(&query),
            &CancellationToken::new(),
        )
        .await
        .unwrap()
        .unwrap();
    let sent = query_rx.recv().await.unwrap();
    assert_eq!(sent["model"], "acp/model");
    assert_eq!(sent["headers"]["authorization"], "Bearer original");
    assert_eq!(sent["query"]["key"], "original");
    assert_eq!(ctx.access.principal.as_ref(), "home-user");
    assert!(ctx.access.is_native_key);
    let call = executor
        .prepare(
            req.clone(),
            owner.credential(),
            Arc::new(ctx.clone()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    executor
        .execute(
            call,
            owner.credential(),
            Arc::new(ctx.clone()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let wire = received.recv().await.unwrap();
    assert_eq!(wire["AuthID"], "");
    assert_eq!(wire["AuthProvider"], "");
    assert_eq!(wire["StorageJSON"], "");
    assert_eq!(wire["Model"], "model");
    let mut credential_executor = executor.clone();
    let Executor::Plugin {
        local, authless, ..
    } = &mut credential_executor
    else {
        panic!("missing plugin executor")
    };
    *local = None;
    *authless = false;
    for (execution, home_local) in [(&executor, true), (&credential_executor, false)] {
        for (operation, streaming) in [
            ("generate", false),
            ("count_tokens", false),
            ("generate", true),
        ] {
            for (code, status, message) in [
                (
                    "authentication_required",
                    StatusCode::UNAUTHORIZED,
                    "login required",
                ),
                (
                    "plugin_quiesced",
                    StatusCode::SERVICE_UNAVAILABLE,
                    "quiesced",
                ),
                (
                    "request_scoped",
                    StatusCode::TOO_MANY_REQUESTS,
                    "upstream busy",
                ),
            ] {
                let mut failed = req.clone();
                failed.operation = Arc::from(operation);
                failed.stream = streaming;
                failed
                    .metadata
                    .insert("home_test_error".into(), json!(code));
                let call = execution
                    .prepare(
                        failed,
                        owner.credential(),
                        Arc::new(ctx.clone()),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                let error = execution
                    .execute(
                        call,
                        owner.credential(),
                        Arc::new(ctx.clone()),
                        CancellationToken::new(),
                    )
                    .await
                    .err()
                    .unwrap();
                if home_local && code != "request_scoped" {
                    assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
                    let body: Value = serde_json::from_slice(&error.body).unwrap();
                    assert_eq!(
                        body["error"]["code"],
                        if code == "plugin_quiesced" {
                            "home_executor_plugin_unavailable"
                        } else {
                            "authentication_required"
                        }
                    );
                } else {
                    assert_eq!(error.status, status);
                    let body: Value = serde_json::from_slice(&error.body).unwrap();
                    assert_eq!(body["error"]["code"], code);
                    assert_eq!(body["error"]["message"], message);
                    assert_eq!(
                        error.message.as_ref(),
                        format!("plugin RPC failed ({code}): {message}")
                    );
                    assert_eq!(error.request_scoped, code == "request_scoped");
                    assert_eq!(
                        error.retry_after,
                        (code == "request_scoped").then_some(Duration::from_secs(7))
                    );
                }
            }
        }
        for (code, status, message) in [
            ("authentication_required", 401, "login required"),
            ("plugin_quiesced", 503, "quiesced"),
            ("request_scoped", 429, "upstream busy"),
        ] {
            let mut failed = req.clone();
            failed.stream = true;
            failed
                .metadata
                .insert("home_test_chunk_error".into(), json!(code));
            let call = execution
                .prepare(
                    failed,
                    owner.credential(),
                    Arc::new(ctx.clone()),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let response = execution
                .execute(
                    call,
                    owner.credential(),
                    Arc::new(ctx.clone()),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let error = response
                .body
                .into_data_stream()
                .next()
                .await
                .unwrap()
                .unwrap_err();
            if home_local && code != "request_scoped" {
                let error = ExecutionError::from_body_error(&error).unwrap();
                assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
                let body: Value = serde_json::from_slice(&error.body).unwrap();
                assert_eq!(
                    body["error"]["code"],
                    if code == "plugin_quiesced" {
                        "home_executor_plugin_unavailable"
                    } else {
                        "authentication_required"
                    }
                );
            } else {
                let mut source: &(dyn std::error::Error + 'static) = &error;
                let detail = loop {
                    if let Some(detail) =
                        source.downcast_ref::<crate::plugin::stream::StreamError>()
                    {
                        break detail;
                    }
                    source = source.source().unwrap();
                };
                assert_eq!(detail.code, code);
                assert_eq!(detail.http_status, status);
                assert_eq!(detail.message, message);
                assert_eq!(
                    detail.retry_after_seconds,
                    (code == "request_scoped").then_some(7)
                );
            }
        }
    }
    let Executor::Plugin {
        local: Some(grant), ..
    } = &executor
    else {
        panic!("missing grant")
    };
    let mut changed = req.clone();
    changed.payload = Bytes::from_static(br#"{"model":"other"}"#);
    assert_eq!(
        grant.validate(&changed).unwrap_err().status,
        StatusCode::BAD_REQUEST
    );
    coordinator.set_plugins(Arc::from([adapter.clone()]));
    assert_eq!(
        grant.validate(&req).unwrap_err().status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    coordinator.set_plugins(grant.plugins.clone());
    grant.validate(&req).unwrap();
    let closed_call = executor
        .prepare(
            req.clone(),
            owner.credential(),
            Arc::new(ctx.clone()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let credential_closed_call = credential_executor
        .prepare(
            req.clone(),
            owner.credential(),
            Arc::new(ctx.clone()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    adapter.native.shutdown();
    let closed = executor
        .execute(
            closed_call,
            owner.credential(),
            Arc::new(ctx.clone()),
            CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(closed.status, StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = serde_json::from_slice(&closed.body).unwrap();
    assert_eq!(body["error"]["code"], "home_executor_plugin_unavailable");
    let closed = credential_executor
        .execute(
            credential_closed_call,
            owner.credential(),
            Arc::new(ctx),
            CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(closed.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(closed.message.as_ref(), "plugin client is closed");
    assert!(closed.body.is_empty());
    drop(owner);
    drop(executor);
    coordinator.clear_home();
    subscription_cancel.cancel();
    let _ = subscription.await;
    stop.cancel();
    peer.await.unwrap();
    tasks.shutdown().await.unwrap();
}
