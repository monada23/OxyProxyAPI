use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{ConnectInfo, State},
    routing::get,
};
use bytes::Bytes;
use http::Request;
use oxyproxy_api::{
    config::Config,
    http::legacy::{
        LegacyOperation, ManagementAuth, ManagementAuthConfig, plugin_operations::PluginOperations,
    },
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::router,
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    future::IntoFuture,
    io::Write,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

fn compile(root: &Path) -> PathBuf {
    let path = root.join(format!(
        "fixture-v1.2.0.{}",
        std::env::consts::DLL_EXTENSION
    ));
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg(format!(
            "-DLOG_PATH={:?}",
            root.join("native.log").to_str().unwrap()
        ))
        .arg("tests/fixtures/compat/legacy_plugin_operations/native.c")
        .arg("-o")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    path
}
async fn call(
    ops: &PluginOperations,
    operation: LegacyOperation,
    path: &str,
    body: Value,
) -> Value {
    let method = match operation {
        LegacyOperation::ListPlugins
        | LegacyOperation::ListPluginStore
        | LegacyOperation::GetPluginConfig
        | LegacyOperation::GetPluginQuota
        | LegacyOperation::GetQuotaProviders => "GET",
        LegacyOperation::PutPluginConfig => "PUT",
        LegacyOperation::PatchPluginConfig | LegacyOperation::PatchPluginEnabled => "PATCH",
        LegacyOperation::DeletePlugin => "DELETE",
        _ => "POST",
    };
    let response = ops
        .handle(
            operation,
            Request::builder()
                .method(method)
                .uri(path)
                .body(if body.is_null() {
                    Body::empty()
                } else {
                    Body::from(serde_json::to_vec(&body).unwrap())
                })
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    json!({"status":status,"body":body})
}
fn normalize(value: &Value, plugins: &Path, index: &str, store: &str) -> Value {
    let encoded = serde_json::to_string(value)
        .unwrap()
        .replace(plugins.to_str().unwrap(), "$PLUGINS")
        .replace(index, "$AUTH_INDEX");
    let encoded = if store.is_empty() {
        encoded
    } else {
        encoded.replace(store, "$STORE")
    };
    let encoded = encoded.replace(&format!(".{}", std::env::consts::DLL_EXTENSION), ".dylib");
    serde_json::from_str(&encoded).unwrap()
}
async fn open(root: &Path, config: Vec<u8>, backend: Option<BackendConfig>) -> Arc<Application> {
    let path = root.join("config.yaml");
    std::fs::write(&path, &config).unwrap();
    Application::open(
        Config::parse_yaml(&config).unwrap(),
        backend.unwrap_or_else(|| BackendConfig::Local {
            auth_dir: root.join("auth"),
            config_path: path,
        }),
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(root.join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap()
}
fn config(root: &Path, extra: &str) -> Vec<u8> {
    format!("# retained head\nport: 8317\nauth-dir: {:?}\nplugins:\n  enabled: true # global stays on\n  dir: {:?}\n  configs:\n    fixture:\n      enabled: true\n      priority: 7\n      mode: safe # retained mode\n      unknown:\n        retained: true\n{extra}---\n# preserved stream\nfuture: value\n",root.join("auth").to_str().unwrap(),root.join("plugins").to_str().unwrap()).into_bytes()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_source_handlers_config_quota_install_disable_delete() {
    use LegacyOperation::*;
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    let binary = compile(&plugins);
    let auth = root.path().join("auth");
    std::fs::create_dir_all(&auth).unwrap();
    std::fs::write(
        auth.join("saved.json"),
        br#"{"type":"codex","access_token":"native-token","email":"fixture@example.test"}"#,
    )
    .unwrap();
    let app = open(root.path(), config(root.path(), ""), None).await;
    let ops = PluginOperations::new(app.clone());
    let index = app
        .scheduler
        .credentials()
        .iter()
        .find(|auth| auth.file_name.as_ref() == "saved.json")
        .unwrap()
        .auth_index
        .to_string();
    let oracle: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_plugin_operations/oracle.json"
    ))
    .unwrap();
    for (name, operation, path, body) in [
        (
            "list_v8",
            ListPlugins,
            "/v8/management/plugins".into(),
            Value::Null,
        ),
        (
            "list_v0",
            ListPlugins,
            "/v0/management/plugins".into(),
            Value::Null,
        ),
        (
            "config",
            GetPluginConfig,
            "/v8/management/plugins/fixture/config".into(),
            Value::Null,
        ),
        (
            "providers",
            GetQuotaProviders,
            "/v0/management/quota/providers".into(),
            Value::Null,
        ),
        (
            "quota_get",
            GetPluginQuota,
            format!("/v0/management/plugins/fixture/quota?auth_index={index}"),
            Value::Null,
        ),
        (
            "quota_fetch",
            FetchPluginQuota,
            "/v0/management/plugins/fixture/quota".into(),
            json!({"auth_index":index}),
        ),
        (
            "quota_credential",
            FetchCredentialQuota,
            "/v0/management/quota/fetch".into(),
            json!({"authIndex":index}),
        ),
        (
            "quota_reset",
            ResetPluginQuota,
            "/v0/management/plugins/fixture/quota/reset".into(),
            json!({"AuthIndex":index}),
        ),
        (
            "quota_credential_reset",
            ResetCredentialQuota,
            "/v0/management/quota/reset".into(),
            json!({"auth_index":index}),
        ),
        (
            "patch",
            PatchPluginConfig,
            "/v0/management/plugins/fixture/config".into(),
            json!({"mode":"fast","unknown":null,"extra":{"x":1}}),
        ),
        (
            "patched_config",
            GetPluginConfig,
            "/v0/management/plugins/fixture/config".into(),
            Value::Null,
        ),
        (
            "put",
            PutPluginConfig,
            "/v0/management/plugins/fixture/config".into(),
            json!({"enabled":true,"priority":7,"mode":"safe"}),
        ),
        (
            "enabled",
            PatchPluginEnabled,
            "/v0/management/plugins/fixture/enabled".into(),
            json!({"enabled":false}),
        ),
    ] {
        let response = call(&ops, operation, &path, body).await;
        assert_eq!(
            normalize(&response, &plugins, &index, ""),
            oracle["responses"][name],
            "{name}"
        );
    }
    assert!(app.config.read().unwrap().value["plugins"]["enabled"] == true);
    assert!(app.plugins.read().unwrap().is_empty());
    let persisted = std::fs::read_to_string(root.path().join("config.yaml")).unwrap();
    assert!(persisted.contains("# retained head"));
    assert!(persisted.contains("# global stays on"));
    assert!(persisted.ends_with("---\n# preserved stream\nfuture: value\n"));
    let reenabled = call(
        &ops,
        PatchPluginEnabled,
        "/v0/management/plugins/fixture/enabled",
        json!({"enabled":true}),
    )
    .await;
    assert_eq!(reenabled["status"], 200);
    assert_eq!(app.plugins.read().unwrap().len(), 1);
    let log = std::fs::read_to_string(plugins.join("native.log")).unwrap();
    assert!(log.lines().any(|line| line == "host.log 0"));
    let fetch = log
        .lines()
        .find(|line| line.starts_with("quota.fetch "))
        .unwrap();
    let request: Value = serde_json::from_str(fetch.trim_start_matches("quota.fetch ")).unwrap();
    assert_eq!(request["auth_index"], index);
    assert_eq!(request["auth_id"], "saved.json");
    assert_eq!(request["provider"], "codex");
    assert!(request["storage_json"].is_string());
    assert!(request["host_callback_id"].is_string());
    assert_eq!(request["host"]["AuthDir"], auth.to_str().unwrap());
    let bytes = std::fs::read(&binary).unwrap();
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    zip.start_file(
        format!("fixture.{}", std::env::consts::DLL_EXTENSION),
        zip::write::SimpleFileOptions::default(),
    )
    .unwrap();
    zip.write_all(&bytes).unwrap();
    let artifact = Bytes::from(zip.finish().unwrap().into_inner());
    let hash = format!("{:x}", Sha256::digest(&artifact));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (os, arch, _) = oxyproxy_api::runtime::plugin_store::current_platform();
    let registry = json!({"schema_version":2,"plugins":[{"id":"fixture","name":"Fixture","description":"Native fixture","author":"fixture","version":"1.2.0","install":{"type":"direct","artifacts":[{"goos":os,"goarch":arch,"url":format!("{origin}/artifact.zip"),"sha256":hash,"size":artifact.len()}]}}]});
    let state = Arc::new((
        Bytes::from(serde_json::to_vec(&registry).unwrap()),
        artifact,
        Mutex::new(Vec::<String>::new()),
    ));
    async fn serve(
        State(state): State<Arc<(Bytes, Bytes, Mutex<Vec<String>>)>>,
        request: Request<Body>,
    ) -> Bytes {
        let path = request.uri().path();
        state.2.lock().unwrap().push(path.into());
        if path == "/artifact.zip" {
            state.1.clone()
        } else {
            state.0.clone()
        }
    }
    let stop = CancellationToken::new();
    let server_stop = stop.clone();
    let server = tokio::spawn(
        axum::serve(
            listener,
            Router::new().fallback(get(serve)).with_state(state.clone()),
        )
        .with_graceful_shutdown(server_stop.cancelled_owned())
        .into_future(),
    );
    let current = std::fs::read_to_string(root.path().join("config.yaml")).unwrap();
    let current=current.replacen("  configs:",&format!("  store-auth:\n    - match: {origin}\n      type: none\n      allow-insecure: true\n  configs:"),1);
    std::fs::write(root.path().join("config.yaml"), current).unwrap();
    app.reload().await.unwrap();
    let ops = PluginOperations::with_store_registry(app.clone(), format!("{origin}/registry.json"));
    let store = call(
        &ops,
        ListPluginStore,
        "/v0/management/plugins/store",
        Value::Null,
    )
    .await;
    assert_eq!(
        normalize(&store, &plugins, &index, &origin),
        oracle["responses"]["store"]
    );
    let installed = call(
        &ops,
        InstallPluginFromStore,
        "/v0/management/plugin-store/fixture/install?version=v1.2.0",
        json!({"version":"1.2.0"}),
    )
    .await;
    assert_eq!(installed["status"], 200, "{installed}");
    assert_eq!(
        normalize(&installed, &plugins, &index, &origin),
        oracle["responses"]["install"]
    );
    let path = PathBuf::from(installed["body"]["path"].as_str().unwrap());
    assert!(path.is_file());
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(app.plugins.read().unwrap().len(), 1);
    assert_eq!(
        app.config.read().unwrap().value["plugins"]["configs"]["fixture"]["store"]["source-id"],
        "official"
    );
    assert!(
        state
            .2
            .lock()
            .unwrap()
            .iter()
            .any(|path| path == "/artifact.zip")
    );
    let deleted = call(
        &ops,
        DeletePlugin,
        "/v0/management/plugins/fixture",
        Value::Null,
    )
    .await;
    assert_eq!(deleted["status"], 200, "{deleted}");
    assert_eq!(
        normalize(&deleted, &plugins, &index, &origin),
        oracle["responses"]["delete"]
    );
    assert_eq!(deleted["body"]["file_deleted"], true);
    assert_eq!(deleted["body"]["configured_removed"], true);
    assert!(!path.exists());
    assert!(app.plugins.read().unwrap().is_empty());
    let discovered = call(
        &ops,
        DeletePlugin,
        "/v0/management/plugins/fixture",
        Value::Null,
    )
    .await;
    assert_eq!(
        normalize(&discovered, &plugins, &index, &origin),
        oracle["responses"]["delete_discovered"]
    );
    assert!(!binary.exists());
    app.shutdown().await.unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn composed_plugin_quota_reset_routes_preserve_fetch_and_management_auth() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    compile(&plugins);
    let auth = root.path().join("auth");
    std::fs::create_dir_all(&auth).unwrap();
    std::fs::write(
        auth.join("saved.json"),
        br#"{"type":"codex","access_token":"native-token","email":"fixture@example.test"}"#,
    )
    .unwrap();
    let app = open(root.path(), config(root.path(), ""), None).await;
    let index = app
        .scheduler
        .credentials()
        .iter()
        .find(|auth| auth.file_name.as_ref() == "saved.json")
        .unwrap()
        .auth_index
        .to_string();
    let redis = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let router = router(app.clone(), redis, None, Some("management-secret".into()))
        .await
        .unwrap();
    let oracle: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_plugin_operations/oracle.json"
    ))
    .unwrap();
    for (method, suffix, expected) in [
        ("POST", "/quota/reset", None),
        ("POST", "/quota/reset", Some("quota_reset")),
        ("DELETE", "/quota", Some("quota_reset")),
        ("POST", "/quota", Some("quota_fetch")),
    ] {
        let mut builder = Request::builder()
            .method(method)
            .uri(format!("/v0/management/plugins/fixture{suffix}"))
            .header("Content-Type", "application/json");
        if expected.is_some() {
            builder = builder.header("Authorization", "Bearer management-secret");
        }
        let mut request = builder
            .body(Body::from(
                serde_json::to_vec(&json!({"auth_index":index})).unwrap(),
            ))
            .unwrap();
        request.extensions_mut().insert(ConnectInfo(
            "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
        ));
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status().as_u16();
        if let Some(name) = expected {
            let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                normalize(&json!({"status":status,"body":body}), &plugins, &index, ""),
                oracle["responses"][name],
                "{method} {suffix}"
            );
        } else {
            assert_eq!(status, 401);
        }
    }
    let log = std::fs::read_to_string(plugins.join("native.log")).unwrap();
    let quota_calls: Vec<_> = log
        .lines()
        .filter_map(|line| line.split_once(' ').map(|(method, _)| method))
        .filter(|method| matches!(*method, "quota.reset" | "quota.fetch"))
        .collect();
    assert_eq!(quota_calls, ["quota.reset", "quota.reset", "quota.fetch"]);
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn management_api_call_and_declarative_probe_use_live_credential_and_request_only_proxy() {
    use LegacyOperation::*;
    let observed = Arc::new(Mutex::new(Vec::<(String, String, Value)>::new()));
    async fn upstream(
        State(observed): State<Arc<Mutex<Vec<(String, String, Value)>>>>,
        request: Request<Body>,
    ) -> (http::HeaderMap, String) {
        let path = request.uri().path().to_owned();
        let auth = request
            .headers()
            .get("authorization")
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        let bytes = to_bytes(request.into_body(), usize::MAX).await.unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        observed.lock().unwrap().push((path, auth, body));
        (
            http::HeaderMap::new(),
            r#"{"plan":"Team","limits":[{"period":"day","left":"3","max":"4"}]}"#.into(),
        )
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server_stop = stop.clone();
    let server = tokio::spawn(
        axum::serve(
            listener,
            Router::new()
                .fallback(upstream)
                .with_state(observed.clone()),
        )
        .with_graceful_shutdown(server_stop.cancelled_owned())
        .into_future(),
    );
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("auth")).unwrap();
    let auth = json!({"type":"codex","token":{"accessToken":"nested-token"},"proxy_url":"http://127.0.0.1:1","quota_probe":{"url":format!("{url}/probe"),"header":{"Authorization":"Bearer $TOKEN$"},"mapping":{"plan":"plan","groups":[{"display_name":"Limits","buckets_path":"limits","window_key":"period","remaining_amount_key":"left","total_amount_key":"max"}]}}});
    std::fs::write(
        root.path().join("auth/saved.json"),
        serde_json::to_vec(&auth).unwrap(),
    )
    .unwrap();
    let bytes = format!(
        "port: 8317\nauth-dir: {:?}\n",
        root.path().join("auth").to_str().unwrap()
    )
    .into_bytes();
    let app = open(root.path(), bytes, None).await;
    let auth = app.scheduler.credentials()[0].clone();
    let ops = PluginOperations::new(app.clone());
    let response=call(&ops,APICall,"/v8/management/requests/api-call",json!({"auth_index":auth.auth_index,"method":"post","url":format!("{url}/call"),"proxy_url":"direct","header":{"Authorization":"Bearer $TOKEN$","Content-Type":"application/json"},"data":"{\"token\":\"$TOKEN$\"}"})).await;
    assert_eq!(response["status"], 200, "{response}");
    assert_eq!(response["body"]["status_code"], 200);
    assert_eq!(
        app.scheduler.credential(&auth.id).unwrap().proxy_url,
        auth.proxy_url
    );
    assert_eq!(observed.lock().unwrap()[0].1, "Bearer nested-token");
    assert_eq!(
        observed.lock().unwrap()[0].2,
        json!({"token":"nested-token"})
    );
    let mut updated = (*auth).clone();
    updated.proxy_url = Arc::from("direct");
    app.scheduler
        .adopt_refresh(&auth, Arc::new(updated))
        .unwrap();
    let probe = call(
        &ops,
        FetchCredentialQuota,
        "/v0/management/quota/fetch",
        json!({"auth_index":auth.auth_index}),
    )
    .await;
    assert_eq!(probe["status"], 200, "{probe}");
    assert_eq!(probe["body"]["subscription"]["plan"], "Team");
    assert_eq!(
        probe["body"]["groups"][0]["buckets"][0]["remainingFraction"],
        0.75
    );
    app.shutdown().await.unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_configuration_persists_selected_git_authority() {
    let root = tempfile::tempdir().unwrap();
    let remote_path = root.path().join("remote.git");
    let remote = git2::Repository::init_bare(&remote_path).unwrap();
    let mirror = root.path().join("mirror");
    let seed = format!(
        "# Git authority\nport: 8317\nauth-dir: {:?}\nplugins:\n  enabled: false\n  dir: {:?}\n",
        root.path().join("auth").to_str().unwrap(),
        root.path().join("plugins").to_str().unwrap()
    )
    .into_bytes();
    let app = Application::open(
        Config::parse_yaml(&seed).unwrap(),
        BackendConfig::Git {
            url: remote_path.to_str().unwrap().into(),
            username: String::new(),
            token: String::new(),
            branch: "main".into(),
            local_path: mirror,
        },
        ApplicationOptions {
            seed: Some(seed),
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(root.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let ops = PluginOperations::new(app.clone());
    let response = call(
        &ops,
        LegacyOperation::PutPluginConfig,
        "/v8/management/plugins/saved/config",
        json!({"enabled":false,"priority":11,"provider_owned":{"kept":true}}),
    )
    .await;
    assert_eq!(response["status"], 200, "{response}");
    let snapshot = app.config_manager.as_ref().unwrap().snapshot().unwrap();
    assert_eq!(
        snapshot.config.value["plugins"]["configs"]["saved"]["priority"],
        11
    );
    let commit = remote
        .find_reference("refs/heads/main")
        .unwrap()
        .peel_to_commit()
        .unwrap();
    let tree = commit.tree().unwrap();
    let entry = tree.get_path(Path::new("config/config.yaml")).unwrap();
    let blob = remote.find_blob(entry.id()).unwrap();
    let config = Config::parse_yaml(blob.content()).unwrap();
    assert_eq!(
        config.value["plugins"]["configs"]["saved"],
        snapshot.config.value["plugins"]["configs"]["saved"]
    );
    assert!(
        std::str::from_utf8(blob.content())
            .unwrap()
            .contains("# Git authority")
    );
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn github_release_catalog_install_and_cache_use_real_tls_loopback() {
    use btls::{
        asn1::Asn1Time,
        bn::BigNum,
        hash::MessageDigest,
        pkey::PKey,
        rsa::Rsa,
        ssl::{Ssl, SslAcceptor, SslMethod},
        x509::{
            X509, X509NameBuilder,
            extension::{BasicConstraints, SubjectAlternativeName},
        },
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = if let Some(root) = std::env::var_os("OXY_PLUGIN_GITHUB_ROOT") {
        PathBuf::from(root)
    } else {
        let root = tempfile::tempdir().unwrap();
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let mut name = X509NameBuilder::new().unwrap();
        name.append_entry_by_text("CN", "api.github.com").unwrap();
        let name = name.build();
        let mut cert = X509::builder().unwrap();
        cert.set_version(2).unwrap();
        cert.set_serial_number(&BigNum::from_u32(91).unwrap().to_asn1_integer().unwrap())
            .unwrap();
        cert.set_subject_name(&name).unwrap();
        cert.set_issuer_name(&name).unwrap();
        cert.set_pubkey(&key).unwrap();
        cert.set_not_before(&Asn1Time::days_from_now(0).unwrap())
            .unwrap();
        cert.set_not_after(&Asn1Time::days_from_now(1).unwrap())
            .unwrap();
        cert.append_extension(&BasicConstraints::new().critical().ca().build().unwrap())
            .unwrap();
        let san = SubjectAlternativeName::new()
            .dns("api.github.com")
            .build(&cert.x509v3_context(None, None))
            .unwrap();
        cert.append_extension(&san).unwrap();
        cert.sign(&key, MessageDigest::sha256()).unwrap();
        let cert = cert.build();
        std::fs::write(root.path().join("ca.pem"), cert.to_pem().unwrap()).unwrap();
        std::fs::write(
            root.path().join("key.pem"),
            key.private_key_to_pem_pkcs8().unwrap(),
        )
        .unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "github_release_catalog_install_and_cache_use_real_tls_loopback",
                "--nocapture",
            ])
            .env("OXY_PLUGIN_GITHUB_ROOT", root.path())
            .env("SSL_CERT_FILE", root.path().join("ca.pem"))
            .env_remove("GITHUB_TOKEN")
            .env_remove("github_token")
            .env_remove("GITSTORE_GIT_TOKEN")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };
    let library = compile(&root);
    let bytes = std::fs::read(library).unwrap();
    let (_, _, ext) = oxyproxy_api::runtime::plugin_store::current_platform();
    let mut archive = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    archive
        .start_file(
            format!("fixture.{ext}"),
            zip::write::SimpleFileOptions::default(),
        )
        .unwrap();
    archive.write_all(&bytes).unwrap();
    let archive = Bytes::from(archive.finish().unwrap().into_inner());
    let hash = format!("{:x}", Sha256::digest(&archive));
    let (os, arch, _) = oxyproxy_api::runtime::plugin_store::current_platform();
    let archive_name = format!("fixture_1.2.0_{os}_{arch}.zip");
    let release = json!({"tag_name":"v1.2.0","assets":[{"name":archive_name,"url":"https://api.github.com/artifact.zip","browser_download_url":"https://api.github.com/artifact.zip"},{"name":"checksums.txt","url":"https://api.github.com/checksums.txt","browser_download_url":"https://api.github.com/checksums.txt"}]});
    let release = Bytes::from(serde_json::to_vec(&release).unwrap());
    let checksum = Bytes::from(format!("{hash}  {archive_name}\n"));
    let registry=Bytes::from_static(br#"{"schema_version":1,"plugins":[{"id":"fixture","name":"Fixture","description":"Native fixture","author":"fixture","version":"1.1.0","repository":"https://github.com/example/fixture"}]}"#);
    let cert = X509::from_pem(&std::fs::read(root.join("ca.pem")).unwrap()).unwrap();
    let key = PKey::private_key_from_pem(&std::fs::read(root.join("key.pem")).unwrap()).unwrap();
    let mut acceptor = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls()).unwrap();
    acceptor.set_certificate(&cert).unwrap();
    acceptor.set_private_key(&key).unwrap();
    let acceptor = Arc::new(acceptor.build());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let observed = calls.clone();
    let stop = CancellationToken::new();
    let server_stop = stop.clone();
    let server = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let accepted = tokio::select! {_=server_stop.cancelled()=>break,accepted=listener.accept()=>accepted.unwrap()};
            let (mut socket, _) = accepted;
            let acceptor = acceptor.clone();
            let calls = observed.clone();
            let registry = registry.clone();
            let release = release.clone();
            let archive = archive.clone();
            let checksum = checksum.clone();
            connections.spawn(async move{
        let mut header=Vec::new();while !header.windows(4).any(|window|window==b"\r\n\r\n"){let mut byte=[0];if socket.read_exact(&mut byte).await.is_err(){return;}header.push(byte[0]);assert!(header.len()<16384);}
        if header.starts_with(b"CONNECT "){
            socket.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n").await.unwrap();let mut tls=tokio_btls::SslStream::new(Ssl::new(acceptor.context()).unwrap(),socket).unwrap();std::pin::Pin::new(&mut tls).accept().await.unwrap();header.clear();while !header.windows(4).any(|window|window==b"\r\n\r\n"){let mut byte=[0];if tls.read_exact(&mut byte).await.is_err(){return;}header.push(byte[0]);assert!(header.len()<16384);}
            let path=std::str::from_utf8(&header).unwrap().split_whitespace().nth(1).unwrap().to_owned();calls.lock().unwrap().push(path.clone());let body=if path=="/artifact.zip"{archive}else if path=="/checksums.txt"{checksum}else{release};tls.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await.unwrap();tls.write_all(&body).await.unwrap();tls.shutdown().await.unwrap();
        }else{
            calls.lock().unwrap().push("registry".into());socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",registry.len()).as_bytes()).await.unwrap();socket.write_all(&registry).await.unwrap();
        }
    });
        }
        while let Some(result) = connections.join_next().await {
            result.unwrap();
        }
    });
    let config=format!("port: 8317\nauth-dir: {:?}\nproxy-url: {proxy}\nplugins:\n  enabled: true\n  dir: {:?}\n  store-auth:\n    - match: http://catalog.test\n      type: none\n      allow-insecure: true\n  configs: {{}}\n",root.join("auth").to_str().unwrap(),root.join("plugins").to_str().unwrap()).into_bytes();
    let app = open(&root, config, None).await;
    let ops = PluginOperations::with_store_registry(
        app.clone(),
        "http://catalog.test/registry.json".into(),
    );
    let catalog = call(
        &ops,
        LegacyOperation::ListPluginStore,
        "/v0/management/plugins/store",
        Value::Null,
    )
    .await;
    assert_eq!(catalog["status"], 200, "{catalog}");
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|path| path.contains("/releases/"))
            .count(),
        0
    );
    let installed = call(
        &ops,
        LegacyOperation::InstallPluginFromStore,
        "/v0/management/plugin-store/fixture/install",
        Value::Null,
    )
    .await;
    assert_eq!(installed["status"], 200, "{installed}");
    assert_eq!(installed["body"]["version"], "1.2.0");
    assert_eq!(
        std::fs::read(installed["body"]["path"].as_str().unwrap()).unwrap(),
        bytes
    );
    assert_eq!(app.plugins.read().unwrap().len(), 1);
    for _ in 0..2 {
        let catalog = call(
            &ops,
            LegacyOperation::ListPluginStore,
            "/v0/management/plugins/store?refresh=true",
            Value::Null,
        )
        .await;
        assert_eq!(catalog["status"], 200, "{catalog}");
        assert_eq!(catalog["body"]["plugins"][0]["version"], "1.2.0");
        assert_eq!(catalog["body"]["plugins"][0]["update_available"], false);
    }
    let recorded = calls.lock().unwrap().clone();
    assert_eq!(
        recorded
            .iter()
            .filter(|path| path.ends_with("/releases/latest"))
            .count(),
        2
    );
    assert!(
        recorded
            .iter()
            .any(|path| path.ends_with("/releases/tags/v1.2.0"))
    );
    assert!(recorded.iter().any(|path| path == "/artifact.zip"));
    assert!(recorded.iter().any(|path| path == "/checksums.txt"));
    app.shutdown().await.unwrap();
    stop.cancel();
    server.await.unwrap();
}
