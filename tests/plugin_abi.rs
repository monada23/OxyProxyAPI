use oxyproxy_api::plugin::{NativePlugin, PluginError};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_allocator_callback_cancellation_and_resident_unload() {
    let directory = tempfile::tempdir().unwrap();
    let library_path: PathBuf = directory.path().join(if cfg!(target_os = "macos") {
        "native.dylib"
    } else if cfg!(windows) {
        "native.dll"
    } else {
        "native.so"
    });
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/plugin/native.c")
        .arg("-o")
        .arg(&library_path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let callbacks = Arc::new(AtomicUsize::new(0));
    let observed = callbacks.clone();
    let ready = Arc::new(tokio::sync::Notify::new());
    let callback_ready = ready.clone();
    let plugin = NativePlugin::load(
        "native-test",
        &library_path,
        Arc::new(move |context, method, request| {
            assert_eq!(context.plugin_id.as_ref(), "native-test");
            assert_eq!(method, "host.log");
            observed.fetch_add(1, Ordering::Relaxed);
            callback_ready.notify_one();
            Ok(request.to_vec())
        }),
    )
    .unwrap();
    let registration = plugin
        .register(CancellationToken::new(), b"plugins: []")
        .await
        .unwrap();
    assert_eq!(registration.schema_version, 11);
    let bytes = b"non-NUL terminated\0binary";
    assert_eq!(
        plugin
            .call(CancellationToken::new(), "executor.execute", bytes)
            .await
            .unwrap(),
        bytes
    );
    let response: Value = plugin
        .rpc(
            CancellationToken::new(),
            "fixture.callback",
            &json!({"ok":true,"result":{"callback":true}}),
        )
        .await
        .unwrap();
    assert_eq!(response, json!({"callback":true}));
    assert_eq!(callbacks.load(Ordering::Relaxed), 1);
    let freed: usize = plugin
        .rpc(CancellationToken::new(), "fixture.frees", &json!({}))
        .await
        .unwrap();
    assert_eq!(freed, 3);
    ready.notified().await;
    let token = CancellationToken::new();
    let task = {
        let plugin = plugin.clone();
        let token = token.clone();
        tokio::spawn(async move {
            plugin
                .rpc::<Value>(token, "fixture.scoped_wait", &json!({}))
                .await
                .unwrap()
        })
    };
    ready.notified().await;
    token.cancel();
    let done = task.await.unwrap();
    assert_eq!(
        done,
        json!({"done":true,"reason":"canceled","error":"context canceled"})
    );
    let error = plugin
        .rpc::<Value>(
            CancellationToken::new(),
            "fixture.structured_error",
            &json!({}),
        )
        .await
        .unwrap_err();
    let PluginError::Rpc(error) = error else {
        panic!("structured RPC error lost");
    };
    assert_eq!(error.http_status, 429);
    assert_eq!(error.retry_after_seconds, Some(0));
    assert!(error.credential_scoped);
    let address = plugin
        .call(CancellationToken::new(), "fixture.late_address", b"")
        .await
        .unwrap();
    let address = usize::from_ne_bytes(address.try_into().unwrap());
    let late = unsafe { std::mem::transmute::<usize, unsafe extern "C" fn() -> i32>(address) };
    plugin.shutdown();
    assert!(matches!(
        plugin
            .call(CancellationToken::new(), "fixture.frees", b"{}")
            .await,
        Err(PluginError::Closed)
    ));
    drop(plugin);
    // This enters the actual mapped native image after logical unload.
    // The fixture returned its own function address before shutdown; calling it
    // now enters the same private image, not a fresh dlopen of the source file.
    assert_ne!(unsafe { late() }, 0);
    assert_eq!(callbacks.load(Ordering::Relaxed), 2);
}

include!("fixtures/plugin/stream_test.rs");

include!("fixtures/plugin/contexts_test.rs");
include!("fixtures/plugin/translation_test.rs");
include!("fixtures/plugin/services_test.rs");
include!("fixtures/plugin/interception_test.rs");
include!("fixtures/plugin/shutdown_test.rs");

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_executor_and_transform_chains_match_cpa_projection() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use bytes::Bytes;
    use http::{HeaderMap, Method, StatusCode};
    use oxyproxy_api::{
        core::{CredentialSnapshot, ExecutionRequest, PreparedRequest, RequestContext},
        plugin::{
            RequestInterceptors, StreamChunkHistory, StreamChunkInterceptRequest,
            TranslationHooks, TranslationInput, adapters::PluginAdapter,
        },
    };
    use std::{collections::BTreeMap, sync::Mutex};

    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("relay.c");
    let library = directory.path().join(if cfg!(target_os = "macos") {
        "relay.dylib"
    } else if cfg!(windows) {
        "relay.dll"
    } else {
        "relay.so"
    });
    std::fs::write(&source, r#"
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef struct { void *ptr; size_t len; } buffer;
typedef struct {
 uint32_t abi_version; void *host_ctx;
 int (*call)(void *, const char *, const uint8_t *, size_t, buffer *);
 void (*free_buffer)(void *, size_t);
} host_api;
typedef struct {
 uint32_t abi_version;
 int (*call)(const char *, const uint8_t *, size_t, buffer *);
 void (*free_buffer)(void *, size_t);
 void (*shutdown)(void);
} plugin_api;
static const host_api *host;
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static void stop(void) {}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
 buffer response = {0};
 int rc = host->call(host->host_ctx, method, request, len, &response);
 if (rc) return rc;
 out->ptr = malloc(response.len);
 if (!out->ptr && response.len) { host->free_buffer(response.ptr, response.len); return 1; }
 memcpy(out->ptr, response.ptr, response.len); out->len = response.len;
 host->free_buffer(response.ptr, response.len); return 0;
}
#if defined(_WIN32)
__declspec(dllexport)
#endif
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
 host = api; out->abi_version = 1; out->call = call;
 out->free_buffer = release; out->shutdown = stop; return 0;
}
"#).unwrap();
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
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
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let replies = Arc::new(Mutex::new(BTreeMap::<(String, String), Value>::new()));
    let observed = Arc::new(Mutex::new(Vec::<(String, String, Value)>::new()));
    let mut natives = Vec::new();
    let mut adapters = Vec::new();
    for id in ["first", "second", "third"] {
        let replies = replies.clone();
        let observed = observed.clone();
        let native = NativePlugin::load(id, &library, Arc::new(move |context, method, body| {
            if method == "plugin.register" {
                return Ok(serde_json::to_vec(&json!({"ok":true,"result":{
                    "schema_version":11,"metadata":{
                        "name":"relay","version":"1","author":"fixture",
                        "githubrepository":"https://example.invalid/fixture"
                    },
                    "capabilities":{
                        "executor":true,"executor_input_formats":["openai"],"executor_output_formats":["openai"],
                        "request_interceptor":true,"response_stream_interceptor":true,
                        "request_normalizer":true,"request_translator":true,
                        "response_before_translator":true,"response_translator":true,"response_after_translator":true
                    }
                }})).unwrap());
            }
            observed.lock().unwrap().push((
                context.plugin_id.to_string(),
                method.to_owned(),
                serde_json::from_slice(body).unwrap(),
            ));
            let key = (context.plugin_id.to_string(), method.to_owned());
            Ok(serde_json::to_vec(
                replies.lock().unwrap().get(&key).expect("unexpected plugin call"),
            ).unwrap())
        })).unwrap();
        adapters.push(
            PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
                .await
                .unwrap(),
        );
        natives.push(native);
    }
    let set_reply = |id: &str, method: &str, value: Value| {
        replies.lock().unwrap().insert((id.to_owned(), method.to_owned()), value);
    };
    for method in [
        "request.normalize",
        "request.translate",
        "response.normalize_before",
        "response.translate",
        "response.normalize_after",
    ] {
        for id in ["first", "second", "third"] {
            set_reply(id, method, json!({"ok":true,"result":null}));
        }
    }
    set_reply("first", "request.normalize", json!({"ok":true,"result":{"Body":[111,110,101]}}));
    set_reply("third", "request.normalize", json!({"ok":true,"result":{"bOdY":"dHdv\r\n"}}));
    set_reply("first", "request.translate", json!({"ok":true,"result":{"Handled":true,"Body":""}}));
    set_reply("second", "request.translate", json!({"ok":true,"result":{"Handled":false,"Body":[116,119,111]}}));
    set_reply("first", "response.normalize_before", json!({"ok":true,"result":{"Body":"invalid!"}}));
    set_reply("second", "response.normalize_before", json!({"ok":true,"result":{"Body":[116,104,114,101,101]}}));
    set_reply("first", "response.translate", json!({"ok":false,"error":{"code":"fixture","message":"fail open"}}));
    set_reply("second", "response.translate", json!({"ok":true,"result":{"body":"Zm91cg=="}}));
    set_reply("third", "response.normalize_after", json!({"ok":true,"result":{"Body":"Zml2ZR=="}}));
    let hooks = TranslationHooks::new(adapters.clone().into());
    for stream in [false, true] {
        let input = || TranslationInput {
            from: "openai",
            to: "claude",
            model: "model",
            original_request: b"original",
            request: b"translated",
            body: Bytes::from_static(b"input"),
            stream,
        };
        assert_eq!(hooks.normalize_request(input(), CancellationToken::new()).await, "two");
        assert_eq!(hooks.translate_request(input(), CancellationToken::new()).await.unwrap(), "two");
        assert_eq!(hooks.normalize_response_before(input(), CancellationToken::new()).await, "three");
        assert_eq!(hooks.translate_response(input(), CancellationToken::new()).await.unwrap(), "four");
        assert_eq!(hooks.normalize_response_after(input(), CancellationToken::new()).await, "five");
        let calls = std::mem::take(&mut *observed.lock().unwrap());
        assert!(!calls.iter().any(|(id, method, _)| id == "third" && method.ends_with(".translate")));
        let third_normalizer = calls
            .iter()
            .find(|(id, method, _)| id == "third" && method == "request.normalize")
            .unwrap();
        assert_eq!(STANDARD.decode(third_normalizer.2["Body"].as_str().unwrap()).unwrap(), b"one");
        for (_, method, request) in calls {
            assert_eq!(request["Stream"], stream);
            assert_eq!(request["FromFormat"], "openai");
            assert_eq!(request["ToFormat"], "claude");
            assert_eq!(request["Model"], "model");
            if method.starts_with("response.") {
                assert_eq!(request["OriginalRequest"], STANDARD.encode(b"original"));
                assert_eq!(request["TranslatedRequest"], STANDARD.encode(b"translated"));
            } else {
                assert!(request.get("OriginalRequest").is_none());
                assert!(request.get("TranslatedRequest").is_none());
            }
        }
    }
    let excluded = hooks.except(" second ");
    assert!(excluded.translate_response(TranslationInput {
        from: "openai", to: "claude", model: "model", original_request: b"", request: b"",
        body: Bytes::from_static(b"input"), stream: false,
    }, CancellationToken::new()).await.is_none());
    assert!(!observed.lock().unwrap().iter().any(|(id, _, _)| id == "second"));
    observed.lock().unwrap().clear();

    let mut request = ExecutionRequest {
        model: Arc::from("model"),
        payload: Bytes::new(),
        original_payload: Bytes::new(),
        source_format: Arc::from("openai"),
        response_format: Arc::from("claude"),
        stream: false,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/original"),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: None,
    };
    let credential = CredentialSnapshot::default();
    set_reply("first", "executor.execute", json!({"ok":true,"result":{
        "payload":[111,107],"headers":{"X-Multi":["one","two"],"X-Nil":null},
        "metadata":{"opaque":{"preserved":true}}
    }}));
    let response = adapters[0]
        .execute_request(&request, &credential, b"", "claude", CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.headers.get_all("x-multi").iter().count(), 2);
    assert_eq!(response.metadata["opaque"]["preserved"], true);
    assert_eq!(axum::body::to_bytes(response.body, 100).await.unwrap(), "ok");
    let calls = std::mem::take(&mut *observed.lock().unwrap());
    let input = &calls[0].2;
    for field in [
        "Headers", "Query", "Payload", "OriginalRequest", "Metadata", "StorageJSON",
        "AuthMetadata", "AuthAttributes",
    ] {
        assert_eq!(input[field], Value::Null, "{field}");
    }
    assert_eq!(input["Format"], "claude");
    assert_eq!(input["SourceFormat"], "openai");
    request.headers.append("x-request", "one".parse().unwrap());
    request.headers.append("x-request", "two".parse().unwrap());
    request.query = vec![("q".into(), "one".into()), ("q".into(), "two".into())];
    request.payload = Bytes::from_static(b"payload");
    request.original_payload = Bytes::from_static(b"original");
    request.metadata.insert("alt".into(), json!("sse"));
    let response = adapters[0]
        .execute_request(&request, &credential, b"{}", "claude", CancellationToken::new())
        .await
        .unwrap();
    drop(response);
    let calls = std::mem::take(&mut *observed.lock().unwrap());
    let input = &calls[0].2;
    assert_eq!(input["Headers"]["X-Request"], json!(["one", "two"]));
    assert_eq!(input["Query"]["q"], json!(["one", "two"]));
    assert_eq!(input["Alt"], "sse");
    assert_eq!(input["Payload"], STANDARD.encode(b"payload"));
    assert_eq!(input["OriginalRequest"], STANDARD.encode(b"original"));
    assert_eq!(input["StorageJSON"], STANDARD.encode(b"{}"));
    for (code, status, credential_scoped) in [
        ("model_not_found", 0, false), ("credential_quota", 0, true),
        ("quota_exceeded", 429, false), ("not_implemented", 0, false),
    ] {
        set_reply("first", "executor.execute", json!({"ok":false,"error":{
            "code":code,"message":"failure","http_status":status,"retry_after_seconds":7
        }}));
        let error = adapters[0]
            .execute_request(&request, &credential, b"", "claude", CancellationToken::new())
            .await
            .err()
            .expect("plugin error must propagate");
        assert_eq!(error.status.as_u16(), if status == 0 { 500 } else { status });
        assert_eq!(error.credential_scoped, credential_scoped);
        assert_eq!(error.headers["retry-after"], "7");
    }
    set_reply("first", "executor.count_tokens", json!({"ok":true,"result":null}));
    request.operation = Arc::from("count_tokens");
    let count = adapters[0]
        .execute_request(&request, &credential, b"", "openai", CancellationToken::new())
        .await
        .unwrap();
    assert!(axum::body::to_bytes(count.body, 100).await.unwrap().is_empty());
    set_reply("first", "executor.http_request", json!({"ok":true,"result":{
        "statuscode":0,"body":[104,116,116,112],"headers":{"X-Nil":null},"Metadata":42,"Payload":false
    }}));
    let response = adapters[0].http_request(&PreparedRequest {
        method: Method::GET, url: "https://example.invalid/".parse().unwrap(),
        headers: HeaderMap::new(), body: Bytes::new(), proxy_override: None,
    }, &credential, b"", CancellationToken::new()).await.unwrap();
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(axum::body::to_bytes(response.body, 100).await.unwrap(), "http");

    let context = Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("trace"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: Default::default(),
        requested_model: Arc::from("model"),
        route: Arc::from("/original"),
        source_format: Arc::from("openai"),
        target_format: Arc::from("claude"),
        session_id: None,
        execution_session_id: None,
        parent_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from(""),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    });
    let chain = RequestInterceptors::new(adapters.into());
    set_reply("first", "request.intercept_after", json!({"ok":true,"result":{
        "bOdY":[111,107],"headers":{"X-Remove":null},"body_edits":null
    }}));
    set_reply("second", "request.intercept_after", json!({"ok":true,"result":{
        "Body":"invalid!","Headers":{"X-Bad":["ignored"]},"Terminate":true
    }}));
    set_reply("third", "request.intercept_after", json!({"ok":true,"result":{
        "terminate":true,"terminatescope":"credential","statuscode":0,"responsebody":[115,116,111,112]
    }}));
    request.headers.insert("x-remove", "old".parse().unwrap());
    observed.lock().unwrap().clear();
    let termination = chain
        .after_auth(&mut request, &context, "claude", CancellationToken::new())
        .await
        .unwrap()
        .unwrap();
    let calls = std::mem::take(&mut *observed.lock().unwrap());
    assert_eq!(calls[0].2["Headers"]["X-Remove"], json!(["old"]));
    assert_eq!(calls[0].2["Headers"]["X-Request"], json!(["one", "two"]));
    assert_eq!(request.payload, "ok");
    assert_eq!(request.original_payload, "ok");
    assert!(!request.headers.contains_key("x-remove"));
    assert!(!request.headers.contains_key("x-bad"));
    assert!(termination.credential_scoped);
    assert_eq!(termination.response.status, StatusCode::FORBIDDEN);
    assert_eq!(axum::body::to_bytes(termination.response.body, 100).await.unwrap(), "stop");

    set_reply("first", "response.intercept_stream_chunk", json!({"ok":true,"result":{
        "Body":[111,110,101],"Headers":{"X-Remove":null}
    }}));
    set_reply("second", "response.intercept_stream_chunk", json!({"ok":true,"result":{
        "Body":"invalid!","DropChunk":true,"Headers":{"X-Bad":["ignored"]}
    }}));
    set_reply("third", "response.intercept_stream_chunk", json!({"ok":true,"result":{
        "bOdY":"dHdv\r\n","dRoPcHuNk":true
    }}));
    let mut headers = HeaderMap::new();
    headers.insert("x-remove", "old".parse().unwrap());
    let response = chain.intercept_stream_chunk(StreamChunkInterceptRequest {
        request_id: "request", source_format: "openai", model: "model", requested_model: "model",
        request_headers: &request.headers, response_headers: &headers, original_request: b"original",
        request_body: b"translated", body: &Bytes::from_static(b"input"),
        history_chunks: &StreamChunkHistory::default(), chunk_index: 0, metadata: &request.metadata,
    }, context, CancellationToken::new()).await;
    assert_eq!(response.body, "two");
    assert!(response.drop_chunk);
    assert!(!response.headers.contains_key("x-remove"));
    assert!(!response.headers.contains_key("x-bad"));
    for native in natives {
        native.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_request_chain_patches_omits_merges_terminates_and_completes() {
    use bytes::Bytes;
    use http_body_util::BodyExt;
    use oxyproxy_api::{
        core::{ExecutionRequest, RequestContext, ScopeSnapshot},
        plugin::{
            CompletionOutcome, RequestCompletion, RequestInterceptors, adapters::PluginAdapter,
        },
    };
    use std::{collections::BTreeMap, sync::Arc};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(if cfg!(target_os = "macos") {
        "interceptor.dylib"
    } else if cfg!(windows) {
        "interceptor.dll"
    } else {
        "interceptor.so"
    });
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/plugin/native.c")
        .arg("-o")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let native = NativePlugin::load(
        "chain",
        &path,
        Arc::new(|_, _, _| Err("unexpected host call".into())),
    )
    .unwrap();
    let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
        .await
        .unwrap();
    let chain = RequestInterceptors::new(Arc::from([adapter]));
    let context = RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("trace"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from("model"),
        route: Arc::from("/original"),
        source_format: Arc::from("openai"),
        target_format: Arc::from("claude"),
        session_id: None,
        execution_session_id: None,
        parent_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from(""),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    };
    let mut request = ExecutionRequest {
        model: Arc::from("model"),
        payload: Bytes::from_static(br#"{"x":1}"#),
        original_payload: Bytes::from_static(br#"{"x":1}"#),
        source_format: Arc::from("openai"),
        response_format: Arc::from("openai"),
        stream: false,
        operation: Arc::from("generate"),
        method: http::Method::POST,
        path: Arc::from("/original"),
        headers: http::HeaderMap::new(),
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: None,
    };
    request.headers.insert("x-remove", "old".parse().unwrap());
    assert!(
        chain
            .except("chain")
            .before_auth(&mut request, &context, CancellationToken::new())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(request.payload, br#"{"x":1}"#.as_slice());
    assert!(
        chain
            .before_auth(&mut request, &context, CancellationToken::new())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(request.payload, br#"{"x":3}"#.as_slice());
    assert_eq!(request.original_payload, br#"{"x":1}"#.as_slice());
    assert_eq!(request.path.as_ref(), "/changed");
    assert!(!request.headers.contains_key("x-remove"));
    assert_eq!(request.headers.get_all("x-chain").iter().count(), 2);
    let terminal = chain
        .after_auth(&mut request, &context, "claude", CancellationToken::new())
        .await
        .unwrap()
        .unwrap();
    assert!(terminal.credential_scoped);
    assert_eq!(terminal.response.status, 409);
    assert_eq!(
        terminal.response.body.collect().await.unwrap().to_bytes(),
        "stop"
    );
    let now = chrono::Utc::now();
    chain
        .complete(RequestCompletion {
            request_id: context.request_id.to_string(),
            trace_id: "trace".into(),
            source_format: "openai".into(),
            model: "model".into(),
            requested_model: "model".into(),
            stream: false,
            outcome: CompletionOutcome::Rejected,
            status_code: 409,
            error: String::new(),
            started_at: now,
            completed_at: now,
            metadata: BTreeMap::new(),
        })
        .await;
    assert_eq!(
        native
            .rpc::<usize>(CancellationToken::new(), "fixture.completed", &json!({}))
            .await
            .unwrap(),
        1
    );
    native.shutdown();
}
