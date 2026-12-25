use axum::{Router, body::Body, routing::post};
use base64::{Engine, engine::general_purpose::STANDARD};
use http::StatusCode;
use oxyproxy_api::{
    config::Config,
    core::{AttemptOutcome, CredentialSnapshot, SelectionRequest, coordinator::Coordinator},
    plugin::{HostDispatcher, NativePlugin, adapters::PluginAdapter},
    providers::{ProviderExecutor, codex::CodexProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, credentials::Credentials},
    scheduler::{Scheduler, SchedulerConfig},
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{
    process::Command,
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

fn coordinator(config: Value) -> Coordinator {
    Coordinator::new(
        Arc::new(Config::parse_yaml(&serde_json::to_vec(&config).unwrap()).unwrap()),
        Arc::new(Scheduler::new(SchedulerConfig::default())),
        Arc::new(ModelRegistry::default()),
        Arc::new(RuntimeTasks::default()),
    )
}

// A real native auth-provider RPC pauses at the host boundary, not at a clock deadline.
async fn auth_plugin(
    directory: &std::path::Path,
    result: Value,
) -> (
    Arc<PluginAdapter>,
    oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let source = directory.join("refresh.c");
    let library = directory.join(format!("refresh.{}", std::env::consts::DLL_EXTENSION));
    let reply = serde_json::to_string(&result.to_string()).unwrap();
    let source_text = r#"
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void *,const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); void (*shutdown)(void); } plugin_api;
static const host_api *host;
static int reply(buffer *out,const char *text) { out->len=strlen(text); out->ptr=malloc(out->len); memcpy(out->ptr,text,out->len); return 0; }
static void release(void *ptr,size_t len) { (void)len; free(ptr); }
static void stop(void) {}
static int call(const char *method,const uint8_t *bytes,size_t len,buffer *out) {
 (void)bytes; (void)len;
 if(!strcmp(method,"plugin.register")) return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"refresh-contract\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"auth_provider\":true}}}");
 if(!strcmp(method,"auth.refresh")) {
  buffer callback={0}; const char *event="{}";
  int rc=host->call(host->host_ctx,"host.log",(const uint8_t *)event,strlen(event),&callback);
  if(callback.ptr) host->free_buffer(callback.ptr,callback.len);
  if(rc) return rc;
  return reply(out,REPLY);
 }
 return reply(out,"{\"ok\":true,\"result\":null}");
}
int cliproxy_plugin_init(const host_api *api,plugin_api *out) { host=api; out->abi_version=1; out->call=call; out->free_buffer=release; out->shutdown=stop; return 0; }
"#.replace("REPLY", &reply);
    std::fs::write(&source, source_text).unwrap();
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg(source)
        .arg("-o")
        .arg(library.as_os_str())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (started, receiver) = oneshot::channel();
    let started = Mutex::new(Some(started));
    let (resume, resumed) = std::sync::mpsc::channel();
    let resumed = Mutex::new(resumed);
    let host: Arc<HostDispatcher> = Arc::new(move |_, method, _| {
        assert_eq!(method, "host.log");
        if let Some(started) = started.lock().unwrap().take() {
            let _ = started.send(());
        }
        resumed.lock().unwrap().recv().unwrap();
        Ok(br#"{"ok":true,"result":null}"#.to_vec())
    });
    let native = NativePlugin::load("refresh-contract", &library, host).unwrap();
    let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
        .await
        .unwrap();
    (adapter, receiver, resume)
}

fn refresh_reply(metadata: &Value) -> Value {
    json!({"ok":true,"result":{"Auth":{"StorageJSON":STANDARD.encode(serde_json::to_vec(metadata).unwrap())}}})
}

fn register_file(coordinator: &Coordinator, files: &Credentials) -> Arc<CredentialSnapshot> {
    let mut auth = (*files.snapshot()[0]).clone();
    auth.models = Arc::from([Arc::from("probe")]);
    auth.capacity = 3;
    auth.attributes
        .insert("inference_verified".into(), "true".into());
    auth.attributes.insert(
        "last_inference_verified_at".into(),
        "2026-01-01T00:00:00Z".into(),
    );
    coordinator.scheduler.register(Arc::new(auth)).unwrap()
}

async fn virtual_refresh(auth: Value, disabled: bool) -> Arc<CredentialSnapshot> {
    let temp = tempfile::tempdir().unwrap();
    let files = Arc::new(Credentials::open(temp.path().join("auth")).unwrap());
    files
        .save(
            "selected.json",
            &json!({
                "type":"fixture",
                "email":"old-label",
                "prefix":"old-prefix",
                "proxy-url":"http://old.invalid",
                "disabled":disabled,
                "access_token":"old",
                "refresh_token":"old-refresh"
            }),
        )
        .unwrap();
    let (plugin, started, resume) =
        auth_plugin(temp.path(), json!({"ok":true,"result":{"Auth":auth}})).await;
    let mut credential = (*files.snapshot()[0]).clone();
    credential.attributes.remove("source_backend");
    let coordinator = coordinator(json!({"port":0}));
    coordinator.set_credentials(files);
    coordinator.set_plugins(Arc::from([plugin.clone()]));
    coordinator
        .register_plugin_auth_provider("fixture".into(), plugin)
        .unwrap();
    coordinator
        .scheduler
        .register(Arc::new(credential))
        .unwrap();
    let refresh_coordinator = coordinator.clone();
    let refresh = tokio::spawn(async move {
        refresh_coordinator
            .management_refresh("selected.json", CancellationToken::new())
            .await
    });
    started.await.unwrap();
    resume.send(()).unwrap();
    refresh.await.unwrap().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_refresh_applies_auth_fields_and_preserves_empty_values() {
    let applied = virtual_refresh(
        json!({
            "FileName":"rotated.json",
            "Label":"new-label",
            "Prefix":"new-prefix",
            "ProxyURL":"http://new.invalid",
            "Disabled":true
        }),
        false,
    )
    .await;
    assert_eq!(applied.file_name.as_ref(), "rotated.json");
    assert_eq!(applied.label.as_ref(), "new-label");
    assert_eq!(applied.prefix.as_ref(), "new-prefix");
    assert_eq!(applied.proxy_url.as_ref(), "http://new.invalid");
    assert!(applied.disabled);
    assert_eq!(applied.status.as_ref(), "disabled");

    let retained = virtual_refresh(
        json!({
            "FileName":"",
            "Label":"",
            "Prefix":"",
            "ProxyURL":""
        }),
        false,
    )
    .await;
    assert_eq!(retained.file_name.as_ref(), "selected.json");
    assert_eq!(retained.label.as_ref(), "old-label");
    assert_eq!(retained.prefix.as_ref(), "old-prefix");
    assert_eq!(retained.proxy_url.as_ref(), "http://old.invalid");
    assert!(!retained.disabled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_refresh_preserves_disabled_auth_when_flag_is_omitted_or_false() {
    for auth in [json!({}), json!({"Disabled":false})] {
        let retained = virtual_refresh(auth, true).await;
        assert!(retained.disabled);
        assert_eq!(retained.status.as_ref(), "disabled");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rotated_plugin_grant_survives_policy_edit_and_retains_runtime_catalog() {
    let temp = tempfile::tempdir().unwrap();
    let files = Arc::new(Credentials::open(temp.path().join("auth")).unwrap());
    let before = json!({"type":"fixture","access_token":"old-access","refresh_token":"old-refresh","note":"before"});
    files.save("selected.json", &before).unwrap();
    let mut after = before.clone();
    after["access_token"] = json!("rotated-access");
    after["refresh_token"] = json!("rotated-refresh");
    let (plugin, started, resume) = auth_plugin(temp.path(), refresh_reply(&after)).await;
    let coordinator = coordinator(json!({"port":0}));
    coordinator.set_credentials(files.clone());
    coordinator.set_plugins(Arc::from([plugin.clone()]));
    coordinator
        .register_plugin_auth_provider("fixture".into(), plugin)
        .unwrap();
    let original = register_file(&coordinator, &files);
    let refresh_coordinator = coordinator.clone();
    let refresh = tokio::spawn(async move {
        refresh_coordinator
            .management_refresh("selected.json", CancellationToken::new())
            .await
    });
    started.await.unwrap();
    files
        .mutate_authoritative(files.snapshot()[0].clone(), |value| {
            value["note"] = json!("operator edit");
            value["priority"] = json!(7);
            Ok(())
        })
        .await
        .unwrap();
    register_file(&coordinator, &files);
    resume.send(()).unwrap();
    let refreshed = refresh.await.unwrap().unwrap();
    assert_eq!(refreshed.metadata["refresh_token"], "rotated-refresh");
    assert_eq!(refreshed.attributes["note"], "operator edit");
    assert_eq!(refreshed.priority, 7);
    assert_eq!(refreshed.models, original.models);
    assert_eq!(refreshed.capacity, 3);
    assert_eq!(refreshed.attributes["inference_verified"], "true");
    assert_eq!(
        refreshed.attributes["last_inference_verified_at"],
        "2026-01-01T00:00:00Z"
    );
    assert_eq!(refreshed.attributes["renewal_verified"], "true");
    assert_eq!(refreshed.attributes["requires_sign_in"], "false");
    assert!(refreshed.refresh_outcome.is_none());
    let disk: Value =
        serde_json::from_slice(&std::fs::read(files.directory().join("selected.json")).unwrap())
            .unwrap();
    assert_eq!(disk["refresh_token"], "rotated-refresh");
    assert_eq!(disk["note"], "operator edit");
    let lease = coordinator
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "fixture".into(),
                model: "probe".into(),
                pinned: Some(refreshed.id.clone()),
                ..Default::default()
            },
            Instant::now(),
        )
        .unwrap();
    assert_eq!(lease.credential.id, refreshed.id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_persisted_grant_can_be_published_before_refresh_adoption() {
    for replaced_registration in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let files = Arc::new(Credentials::open(temp.path().join("auth")).unwrap());
        let before = json!({"type":"fixture","access_token":"old","refresh_token":"old-refresh"});
        files.save("selected.json", &before).unwrap();
        let mut after = before;
        after["access_token"] = json!("completed-access");
        after["refresh_token"] = json!("completed-refresh");
        let (plugin, started, resume) = auth_plugin(temp.path(), refresh_reply(&after)).await;
        let coordinator = coordinator(json!({"port":0}));
        coordinator.set_credentials(files.clone());
        coordinator.set_plugins(Arc::from([plugin.clone()]));
        coordinator
            .register_plugin_auth_provider("fixture".into(), plugin)
            .unwrap();
        let original = register_file(&coordinator, &files);
        let refresh_coordinator = coordinator.clone();
        let refresh = tokio::spawn(async move {
            refresh_coordinator
                .management_refresh("selected.json", CancellationToken::new())
                .await
        });
        started.await.unwrap();
        // Publish the exact completed file while adoption is paused at the plugin boundary.
        files.save("selected.json", &after).unwrap();
        if replaced_registration {
            coordinator.scheduler.remove("selected.json");
        }
        let mut published = (*files.snapshot()[0]).clone();
        published.models = original.models.clone();
        published.capacity = original.capacity;
        coordinator
            .scheduler
            .replace(vec![Arc::new(published)])
            .unwrap();
        let published = coordinator.scheduler.credential(&original.id).unwrap();
        resume.send(()).unwrap();
        let result = refresh.await.unwrap();
        if replaced_registration {
            assert_eq!(result.unwrap_err().status, StatusCode::CONFLICT);
            assert_ne!(published.registration_epoch, original.registration_epoch);
        } else {
            let adopted = result.unwrap();
            assert_eq!(adopted.metadata["refresh_token"], "completed-refresh");
            assert_eq!(adopted.registration_epoch, original.registration_epoch);
            assert!(adopted.credential_version > published.credential_version);
            assert_eq!(adopted.models, original.models);
            assert_eq!(adopted.capacity, original.capacity);
            assert_eq!(adopted.attributes["renewal_verified"], "true");
            assert_eq!(adopted.attributes["inference_verified"], "true");
            assert!(adopted.refresh_outcome.is_none());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn virtual_refresh_merges_deltas_onto_concurrently_published_policy() {
    let temp = tempfile::tempdir().unwrap();
    let files = Arc::new(Credentials::open(temp.path().join("auth")).unwrap());
    let before = json!({"type":"fixture","access_token":"old","refresh_token":"old-refresh","note":"before","remove_me":"before","retained":"before","siwc":{"refresh_token":"nested","client_id":"client","label":"before"}});
    files.save("selected.json", &before).unwrap();
    let mut after = before.clone();
    after["access_token"] = json!("rotated-access");
    after["refresh_token"] = json!("rotated-refresh");
    after["refresh_detail"] = json!("provider delta");
    after["retained"] = json!("provider edit");
    after["siwc"]["refresh_token"] = json!("nested-rotated");
    after.as_object_mut().unwrap().remove("remove_me");
    let (plugin, started, resume) = auth_plugin(temp.path(), refresh_reply(&after)).await;
    let coordinator = coordinator(json!({"port":0}));
    coordinator.set_credentials(files.clone());
    coordinator.set_plugins(Arc::from([plugin.clone()]));
    coordinator
        .register_plugin_auth_provider("fixture".into(), plugin)
        .unwrap();
    let mut original = (*register_file(&coordinator, &files)).clone();
    original.attributes.insert(
        "virtual_source".into(),
        files
            .directory()
            .join("selected.json")
            .to_string_lossy()
            .into(),
    );
    original
        .metadata
        .insert("operator_removed".into(), json!("before"));
    let original = coordinator.scheduler.register(Arc::new(original)).unwrap();
    let refresh_coordinator = coordinator.clone();
    let refresh = tokio::spawn(async move {
        refresh_coordinator
            .management_refresh("selected.json", CancellationToken::new())
            .await
    });
    started.await.unwrap();
    let source = files
        .mutate_authoritative(files.snapshot()[0].clone(), |value| {
            value["priority"] = json!(17);
            value["weight"] = json!(4);
            value["prefix"] = json!("operator-prefix");
            value["disabled"] = json!(true);
            value["proxy_url"] = json!("http://operator.invalid");
            value["note"] = json!("operator edit");
            Ok(())
        })
        .await
        .unwrap();
    let mut current = (*original).clone();
    current.priority = source.priority;
    current.weight = source.weight;
    current.prefix = source.prefix.clone();
    current.disabled = source.disabled;
    current.status = source.status.clone();
    current.proxy_url = source.proxy_url.clone();
    current.pool_generation = 9;
    current.models = Arc::from([Arc::from("new-catalog")]);
    current.capacity = 5;
    current
        .metadata
        .insert("note".into(), json!("operator edit"));
    current
        .metadata
        .insert("retained".into(), json!("operator edit"));
    current
        .metadata
        .insert("new_policy".into(), json!({"keep":true}));
    current.metadata.remove("operator_removed");
    current.metadata.get_mut("siwc").unwrap()["label"] = json!("operator label");
    current
        .attributes
        .insert("note".into(), "operator edit".into());
    current
        .attributes
        .insert("header:X-Operator".into(), "keep".into());
    coordinator
        .scheduler
        .replace(vec![Arc::new(current)])
        .unwrap();
    let published = coordinator.scheduler.credential(&original.id).unwrap();
    resume.send(()).unwrap();
    let adopted = refresh.await.unwrap().unwrap();
    assert_eq!(adopted.metadata["refresh_token"], "rotated-refresh");
    assert_eq!(adopted.metadata["refresh_detail"], "provider delta");
    assert_eq!(adopted.metadata["retained"], "operator edit");
    assert_eq!(adopted.metadata["new_policy"], json!({"keep":true}));
    assert!(!adopted.metadata.contains_key("remove_me"));
    assert!(!adopted.metadata.contains_key("operator_removed"));
    assert_eq!(adopted.metadata["siwc"]["refresh_token"], "nested-rotated");
    assert_eq!(adopted.metadata["siwc"]["label"], "operator label");
    assert_eq!(adopted.priority, published.priority);
    assert_eq!(adopted.weight, published.weight);
    assert_eq!(adopted.prefix, published.prefix);
    assert_eq!(adopted.disabled, published.disabled);
    assert_eq!(adopted.status, published.status);
    assert_eq!(adopted.proxy_url, published.proxy_url);
    assert_eq!(adopted.pool_generation, published.pool_generation);
    assert_eq!(adopted.models, published.models);
    assert_eq!(adopted.capacity, published.capacity);
    assert_eq!(adopted.attributes["note"], "operator edit");
    assert_eq!(adopted.attributes["header:X-Operator"], "keep");
    assert!(adopted.refresh_outcome.is_none());
    let disk: Value =
        serde_json::from_slice(&std::fs::read(files.directory().join("selected.json")).unwrap())
            .unwrap();
    assert_eq!(
        disk["refresh_token"], before["refresh_token"],
        "virtual refresh must not persist into its physical source"
    );
    assert_eq!(disk["priority"], 17);
    assert_eq!(disk["note"], "operator edit");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_flight_refresh_cannot_replace_an_operator_grant_or_resurrect_deleted_auth() {
    for deleted in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let files = Arc::new(Credentials::open(temp.path().join("auth")).unwrap());
        let before = json!({"type":"fixture","access_token":"old","refresh_token":"old-refresh"});
        files.save("selected.json", &before).unwrap();
        let mut after = before.clone();
        after["access_token"] = json!("rotated");
        after["refresh_token"] = json!("rotated-refresh");
        let (plugin, started, resume) = auth_plugin(temp.path(), refresh_reply(&after)).await;
        let coordinator = coordinator(json!({"port":0}));
        coordinator.set_credentials(files.clone());
        coordinator.set_plugins(Arc::from([plugin.clone()]));
        coordinator
            .register_plugin_auth_provider("fixture".into(), plugin)
            .unwrap();
        register_file(&coordinator, &files);
        let refresh_coordinator = coordinator.clone();
        let refresh = tokio::spawn(async move {
            refresh_coordinator
                .management_refresh("selected.json", CancellationToken::new())
                .await
        });
        started.await.unwrap();
        if deleted {
            files
                .remove_management_authoritative("selected.json")
                .await
                .unwrap();
            coordinator.scheduler.remove("selected.json");
        } else {
            let mut replacement = before;
            replacement["refresh_token"] = json!("replacement-refresh");
            files
                .save_bytes_authoritative(
                    "selected.json",
                    &serde_json::to_vec(&replacement).unwrap(),
                )
                .await
                .unwrap();
            register_file(&coordinator, &files);
        }
        resume.send(()).unwrap();
        assert!(refresh.await.unwrap().is_err());
        let path = files.directory().join("selected.json");
        if deleted {
            assert!(!path.exists());
        } else {
            let disk: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert_eq!(disk["refresh_token"], "replacement-refresh");
            assert_eq!(
                coordinator
                    .scheduler
                    .credential("selected.json")
                    .unwrap()
                    .metadata["refresh_token"],
                "replacement-refresh"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_plugin_renewal_preserves_inference_and_records_only_safe_error_state() {
    let temp = tempfile::tempdir().unwrap();
    let files = Arc::new(Credentials::open(temp.path().join("auth")).unwrap());
    files.save("selected.json", &json!({"type":"fixture","access_token":"access-secret","refresh_token":"refresh-secret"})).unwrap();
    let (plugin, started, resume) = auth_plugin(temp.path(), json!({"ok":false,"error":{"code":"invalid_grant","http_status":401,"message":"invalid_grant refresh-secret access-secret"}})).await;
    let coordinator = coordinator(json!({"port":0}));
    coordinator.set_credentials(files.clone());
    coordinator.set_plugins(Arc::from([plugin.clone()]));
    coordinator
        .register_plugin_auth_provider("fixture".into(), plugin)
        .unwrap();
    register_file(&coordinator, &files);
    let refresh_coordinator = coordinator.clone();
    let refresh = tokio::spawn(async move {
        refresh_coordinator
            .management_refresh("selected.json", CancellationToken::new())
            .await
    });
    started.await.unwrap();
    resume.send(()).unwrap();
    let error = refresh.await.unwrap().unwrap_err();
    assert!(!error.message.contains("refresh-secret"));
    assert!(!error.message.contains("access-secret"));
    assert!(!String::from_utf8_lossy(&error.body).contains("refresh-secret"));
    let resulting = coordinator.scheduler.credential("selected.json").unwrap();
    assert_eq!(resulting.attributes["requires_sign_in"], "true");
    assert_eq!(resulting.attributes["renewal_verified"], "false");
    assert_eq!(resulting.attributes["inference_verified"], "true");
    assert_eq!(
        resulting.attributes["last_inference_verified_at"],
        "2026-01-01T00:00:00Z"
    );
    assert!(
        !resulting
            .attributes
            .values()
            .any(|value| value.contains("refresh-secret") || value.contains("access-secret"))
    );
}

#[tokio::test]
async fn synthesis_canonicalizes_uploaded_aliases_without_rewriting_raw_bytes() {
    let temp = tempfile::tempdir().unwrap();
    let files = Credentials::open(temp.path().to_path_buf()).unwrap();
    let raw = br#"{ "type":"codex", "proxy-url":"http://127.0.0.1:9", "excluded-models":["*"], "fingerprint-profile":"fixture", "request-retry":2, "unknown":{"precise":1.2300} }"#;
    files
        .save_bytes_authoritative("uploaded.json", raw)
        .await
        .unwrap();
    let auth = files.snapshot()[0].clone();
    assert_eq!(auth.proxy_url.as_ref(), "http://127.0.0.1:9");
    assert_eq!(auth.attributes["excluded_models"], "*");
    assert_eq!(auth.attributes["fingerprint_profile"], "fixture");
    assert_eq!(auth.metadata["request_retry"], 2);
    assert!(!auth.metadata.contains_key("proxy-url"));
    assert_eq!(
        std::fs::read(temp.path().join("uploaded.json")).unwrap(),
        raw
    );
}

#[tokio::test]
async fn codex_verification_requires_real_completion_and_resolves_selected_alias() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let (body, body_rx) = tokio::sync::watch::channel(String::new());
    let upstream = Router::new().route(
        "/responses",
        post(move |axum::Json(value): axum::Json<Value>| {
            let sent = sent.clone();
            let body = body_rx.borrow().clone();
            async move {
                sent.send(value["model"].clone()).unwrap();
                http::Response::builder()
                    .header("content-type", "text/event-stream")
                    .body(Body::from(body))
                    .unwrap()
            }
        }),
    );
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, upstream)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    let config = json!({"port":0,"oauth-model-alias":{"codex":[{"name":"upstream-probe","alias":"friendly"}]}});
    let coordinator = coordinator(config.clone());
    coordinator.register_executor(
        "codex".into(),
        Arc::new(ProviderExecutor::Codex(CodexProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            None,
            Arc::new(config),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        ))),
    );
    let auth = coordinator
        .scheduler
        .register(Arc::new(CredentialSnapshot {
            id: "selected".into(),
            provider: "codex".into(),
            status: "active".into(),
            models: Arc::from([Arc::from("team/friendly")]),
            prefix: Arc::from("team"),
            attributes: [("base_url".into(), endpoint)].into_iter().collect(),
            metadata: [("access_token".into(), json!("local-fixture-token"))]
                .into_iter()
                .collect(),
            ..Default::default()
        }))
        .unwrap();
    coordinator.registry.register(
        auth.id.clone(),
        auth.provider.clone(),
        Arc::from([Arc::new(ModelInfo {
            id: "team/friendly".into(),
            ..Default::default()
        })]),
    );
    let retained = coordinator
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "codex".into(),
                model: "team/friendly".into(),
                pinned: Some(auth.id.clone()),
                ..Default::default()
            },
            Instant::now(),
        )
        .unwrap();
    for terminal in [
        r#"{"type":"response.created","response":{"id":"probe","status":"in_progress"}}"#,
        r#"{"type":"response.incomplete","response":{"id":"probe","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}"#,
        r#"{"type":"response.failed","response":{"id":"probe","status":"failed","error":{"code":"server_error","message":"fixture"}}}"#,
        r#"{"type":"response.completed","response":{"id":"probe","status":"completed","output":[]}}"#,
    ] {
        body.send_replace(format!("data: {terminal}\n\n"));
        let result = coordinator
            .management_verify("selected", "team/friendly", CancellationToken::new())
            .await;
        assert_eq!(received.recv().await.unwrap(), json!("upstream-probe"));
        if terminal.contains("response.completed") {
            assert_eq!(result.unwrap().attributes["inference_verified"], "true");
        } else {
            assert_eq!(result.unwrap_err().status, StatusCode::BAD_GATEWAY);
            assert!(
                !coordinator
                    .scheduler
                    .credential("selected")
                    .unwrap()
                    .attributes
                    .contains_key("inference_verified")
            );
        }
    }
    body.send_replace("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"probe\",\"status\":\"completed\",\"output\":[]}}\n\n".into());
    let automatic = coordinator
        .management_verify("selected", "", CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(automatic.attributes["inference_verified"], "true");
    assert_eq!(received.recv().await.unwrap(), json!("upstream-probe"));
    coordinator.scheduler.complete(
        retained,
        AttemptOutcome {
            success: false,
            status: Some(429),
            credential_scoped: true,
            ..Default::default()
        },
    );
    assert!(
        coordinator
            .scheduler
            .auth_observation("selected", Instant::now(), chrono::Utc::now())
            .unwrap()
            .failed
            > 0
    );
    stop.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn codex_disk_adoption_keeps_selection_but_does_not_claim_upstream_renewal() {
    let temp = tempfile::tempdir().unwrap();
    let files = Arc::new(Credentials::open(temp.path().to_path_buf()).unwrap());
    let original = json!({"type":"codex","access_token":"old","refresh_token":"old-refresh","expired":"2099-01-01T00:00:00Z"});
    files.save("selected.json", &original).unwrap();
    let config = json!({"port":0});
    let coordinator = coordinator(config.clone());
    coordinator.set_credentials(files.clone());
    register_file(&coordinator, &files);
    coordinator.register_executor(
        "codex".into(),
        Arc::new(ProviderExecutor::Codex(CodexProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            Some(files.clone()),
            None,
            Arc::new(config),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        ))),
    );
    let mut disk = original;
    disk["access_token"] = json!("disk-access");
    disk["refresh_token"] = json!("disk-refresh");
    files.save("selected.json", &disk).unwrap();
    let adopted = coordinator
        .management_refresh("selected.json", CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(adopted.metadata["refresh_token"], "disk-refresh");
    assert_eq!(adopted.models.as_ref(), &[Arc::<str>::from("probe")]);
    assert_eq!(adopted.capacity, 3);
    assert!(!adopted.attributes.contains_key("renewal_verified"));
    assert!(!adopted.attributes.contains_key("inference_verified"));
    assert!(adopted.refresh_outcome.is_none());
    let wire = serde_json::to_value(&adopted).unwrap();
    assert!(wire.get("refresh_outcome").is_none());
}

#[tokio::test]
async fn verification_applies_only_to_older_quota_and_preserves_sibling_cooldowns() {
    for concurrent in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (entered, mut received) = tokio::sync::mpsc::channel(1);
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let gate = release.clone();
        let peer = Router::new().route("/responses", post(move || {
            let entered = entered.clone();
            let gate = gate.clone();
            async move {
                entered.send(()).await.unwrap();
                gate.acquire().await.unwrap().forget();
                http::Response::builder().header("content-type", "text/event-stream")
                    .body(Body::from("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"probe\",\"status\":\"completed\",\"output\":[]}}\n\n")).unwrap()
            }
        }));
        let server = tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
        let config = json!({"port":0});
        let coordinator = coordinator(config.clone());
        coordinator.register_executor(
            "codex".into(),
            Arc::new(ProviderExecutor::Codex(CodexProvider::new(
                Arc::new(Transport::new(TransportConfig::default()).unwrap()),
                None,
                None,
                Arc::new(config),
                Arc::new(Catalogs::embedded().unwrap()),
                None,
            ))),
        );
        coordinator
            .scheduler
            .register(Arc::new(CredentialSnapshot {
                id: "selected".into(),
                provider: "codex".into(),
                status: "active".into(),
                models: Arc::from([Arc::from("gpt-5"), Arc::from("sibling")]),
                attributes: [
                    ("api_key".into(), "fixture".into()),
                    ("base_url".into(), endpoint),
                ]
                .into_iter()
                .collect(),
                ..Default::default()
            }))
            .unwrap();
        let selection = SelectionRequest {
            provider: "codex".into(),
            model: "gpt-5".into(),
            ..Default::default()
        };
        if !concurrent {
            let sibling = coordinator
                .scheduler
                .acquire(
                    &SelectionRequest {
                        model: "sibling".into(),
                        ..selection.clone()
                    },
                    Instant::now(),
                )
                .unwrap();
            coordinator.scheduler.complete(
                sibling,
                AttemptOutcome {
                    status: Some(429),
                    ..Default::default()
                },
            );
            let lease = coordinator
                .scheduler
                .acquire(&selection, Instant::now())
                .unwrap();
            coordinator.scheduler.complete(
                lease,
                AttemptOutcome {
                    status: Some(429),
                    credential_scoped: true,
                    ..Default::default()
                },
            );
        }
        let mut probe =
            Box::pin(coordinator.management_verify("selected", "gpt-5", CancellationToken::new()));
        tokio::select! {
            result = &mut probe => panic!("probe completed before loopback response: {result:?}"),
            entry = received.recv() => assert!(entry.is_some()),
        }
        if concurrent {
            let lease = coordinator
                .scheduler
                .acquire(&selection, Instant::now())
                .unwrap();
            coordinator.scheduler.complete(
                lease,
                AttemptOutcome {
                    status: Some(429),
                    ..Default::default()
                },
            );
        }
        release.add_permits(1);
        let result = probe.await;
        if concurrent {
            let error = result.unwrap_err();
            assert_eq!(error.status, StatusCode::CONFLICT);
            assert!(error.message.contains("still cooling down"));
            assert!(
                !coordinator
                    .scheduler
                    .credential("selected")
                    .unwrap()
                    .attributes
                    .contains_key("inference_verified")
            );
        } else {
            assert_eq!(result.unwrap().attributes["inference_verified"], "true");
            drop(
                coordinator
                    .scheduler
                    .acquire(&selection, Instant::now())
                    .unwrap(),
            );
            assert!(
                coordinator
                    .scheduler
                    .acquire(
                        &SelectionRequest {
                            model: "sibling".into(),
                            ..selection
                        },
                        Instant::now()
                    )
                    .is_err()
            );
        }
        server.abort();
        let _ = server.await;
    }
}

#[tokio::test]
async fn verification_waiting_for_refresh_fences_a_replaced_grant() {
    let config = json!({"port":0});
    let coordinator = coordinator(config.clone());
    coordinator.register_executor(
        "codex".into(),
        Arc::new(ProviderExecutor::Codex(CodexProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            None,
            Arc::new(config),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        ))),
    );
    let credential = coordinator
        .scheduler
        .register(Arc::new(CredentialSnapshot {
            id: "selected".into(),
            provider: "codex".into(),
            status: "active".into(),
            metadata: [
                ("access_token".into(), json!("original")),
                ("refresh_token".into(), json!("fixture-refresh")),
                ("expired".into(), json!("2000-01-01T00:00:00Z")),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        }))
        .unwrap();
    let gate = coordinator.scheduler.refresh_gate("selected").unwrap();
    let guard = gate.lock().await;
    let mut probe =
        Box::pin(coordinator.management_verify("selected", "gpt-5", CancellationToken::new()));
    assert!(futures_util::poll!(&mut probe).is_pending());
    let mut replacement = (*credential).clone();
    replacement
        .metadata
        .insert("access_token".into(), json!("replacement"));
    coordinator
        .scheduler
        .adopt_refresh(&credential, Arc::new(replacement))
        .unwrap();
    drop(guard);
    let error = probe.await.unwrap_err();
    assert_eq!(error.status, StatusCode::CONFLICT);
    assert!(error.message.contains("replaced during verification"));
    assert_eq!(
        coordinator
            .scheduler
            .credential("selected")
            .unwrap()
            .metadata["access_token"],
        "replacement"
    );
}
