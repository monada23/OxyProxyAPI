use axum::body::{Body, to_bytes};
use http::{Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    http::legacy::{LegacyOperation, auth_operations::AuthOperations},
    runtime::{
        RuntimeError,
        assembly::{Application, ApplicationOptions},
        backends::{
            Authority, BackendConfig, LocalStore,
            s3::{S3Config, S3Store},
        },
        credentials::{CodexRefreshPatch, Credentials},
    },
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{sync::Arc, task::Poll, time::Duration};

#[tokio::test]
async fn config_reload_rebinds_existing_consumers_and_management_saves() {
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("old");
    let new = root.path().join("new");
    std::fs::create_dir_all(&old).unwrap();
    std::fs::create_dir_all(&new).unwrap();
    let old_value =
        json!({"type":"codex","access_token":"old-access","refresh_token":"old-refresh"});
    let new_value =
        json!({"type":"codex","access_token":"new-access","refresh_token":"new-refresh"});
    std::fs::write(old.join("old.json"), old_value.to_string()).unwrap();
    std::fs::write(old.join("shared.json"), old_value.to_string()).unwrap();
    std::fs::write(new.join("new.json"), new_value.to_string()).unwrap();
    std::fs::write(new.join("shared.json"), old_value.to_string()).unwrap();
    let path = root.path().join("config.yaml");
    let bytes = serde_json::to_vec(&json!({
        "config-version":8,
        "server":{"port":8317},
        "oauth":{"auth-dir":old},
    }))
    .unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir: old.clone(),
            config_path: path,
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
    let files = app.credentials.as_ref().unwrap().clone();
    let authority = app.authority.as_ref().unwrap().clone();
    let management = AuthOperations::new(app.clone());
    let stale = files
        .snapshot()
        .iter()
        .find(|auth| auth.file_name.as_ref() == "shared.json")
        .unwrap()
        .clone();
    let old_journal = authority.refresh_journal().unwrap();
    let key = "a".repeat(64);
    assert!(old_journal.claim(&key).await.unwrap());
    old_journal.mark_dispatched(&key).await.unwrap();
    assert!(app.scheduler.credential("old.json").is_some());
    let snapshot = app.config_manager.as_ref().unwrap().snapshot().unwrap();
    let mut document = Config::document_value(&snapshot.bytes).unwrap();
    document["oauth"]["auth-dir"] = json!(new);
    app.management_commit_config(
        Some(&snapshot.etag),
        &serde_json::to_vec(&document).unwrap(),
    )
    .await
    .unwrap();
    app.reload().await.unwrap();
    assert!(Arc::ptr_eq(&files, app.credentials.as_ref().unwrap()));
    assert!(Arc::ptr_eq(&authority, app.authority.as_ref().unwrap()));
    assert_eq!(files.directory(), new);
    assert_eq!(authority.auth_dir(), new);
    assert!(app.scheduler.credential("old.json").is_none());
    assert!(app.registry.models_for_credential("old.json").is_none());
    assert_eq!(
        app.scheduler.credential("new.json").unwrap().metadata["access_token"],
        "new-access"
    );
    let saved =
        json!({"type":"codex","access_token":"saved-access","refresh_token":"saved-refresh"});
    let response = management
        .handle(
            LegacyOperation::UploadAuthFileV8,
            Request::builder()
                .method("POST")
                .uri("/v8/management/auth/files?name=saved.json")
                .header("content-type", "application/json")
                .body(Body::from(saved.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(new.join("saved.json")).unwrap()).unwrap(),
        saved
    );
    assert!(!old.join("saved.json").exists());
    assert!(app.scheduler.credential("saved.json").is_some());
    let response = management
        .handle(
            LegacyOperation::DownloadAuthFile,
            Request::builder()
                .uri("/download?name=saved.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 1 << 20).await.unwrap())
            .unwrap(),
        saved
    );
    let refreshed = files
        .refresh(
            files
                .snapshot()
                .iter()
                .find(|auth| auth.file_name.as_ref() == "new.json")
                .unwrap()
                .clone(),
            |_| async { Ok(json!({"access_token":"refreshed-access"})) },
        )
        .await
        .unwrap();
    assert_eq!(refreshed.metadata["access_token"], "refreshed-access");
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(new.join("new.json")).unwrap()).unwrap()["access_token"],
        "refreshed-access"
    );
    assert!(matches!(
        files
            .refresh(stale.clone(), |_| async {
                Ok(json!({"access_token":"stale"}))
            })
            .await,
        Err(RuntimeError::StaleCredential)
    ));
    assert!(matches!(
        files
            .mutate_authoritative(stale.clone(), |value| {
                value["disabled"] = json!(true);
                Ok(())
            })
            .await,
        Err(RuntimeError::StaleCredential)
    ));
    let mut after = old_value.clone();
    after["access_token"] = json!("stale");
    let patch = CodexRefreshPatch::new(&old_value, &after, true, false);
    assert!(matches!(
        files.apply_codex_patch(&stale, &patch).await,
        Err(RuntimeError::StaleCredential)
    ));
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(new.join("shared.json")).unwrap()).unwrap(),
        old_value
    );
    old_journal
        .complete(&key, br#"{"access_token":"old-receipt"}"#)
        .await
        .unwrap();
    assert!(
        old.join(".codex-refresh")
            .join(&key)
            .join("receipt")
            .is_file()
    );
    let new_journal = authority.refresh_journal().unwrap();
    assert!(new_journal.read(&key).await.unwrap().is_none());
    assert!(new_journal.claim(&key).await.unwrap());
    new_journal.release_before_send(&key).await.unwrap();
    authority.save_auth("authority.json", &saved).await.unwrap();
    assert!(new.join("authority.json").is_file());
    assert!(!old.join("authority.json").exists());
    files
        .remove_management_authoritative("saved.json")
        .await
        .unwrap();
    app.reload().await.unwrap();
    assert!(!new.join("saved.json").exists());
    assert!(app.scheduler.credential("saved.json").is_none());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn rebind_waits_for_refresh_and_publishes_an_empty_new_directory() {
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("old");
    let new = root.path().join("new");
    let authority = Arc::new(Authority::Local(
        LocalStore::open(old.clone(), root.path().join("config.yaml")).unwrap(),
    ));
    let files = Arc::new(Credentials::open_with_authority(authority.clone()).unwrap());
    files
        .save_authoritative(
            "selected.json",
            &json!({"type":"codex","access_token":"before","refresh_token":"grant"}),
        )
        .await
        .unwrap();
    let original = files.snapshot()[0].clone();
    let (started, start) = tokio::sync::oneshot::channel();
    let (finish, finished) = tokio::sync::oneshot::channel();
    let task_files = files.clone();
    let refresh = tokio::spawn(async move {
        task_files
            .refresh(original, |_| async move {
                started.send(()).unwrap();
                finished.await.unwrap();
                Ok(json!({"access_token":"after"}))
            })
            .await
    });
    start.await.unwrap();
    let rebind = files.rebind_directory(new.to_str().unwrap());
    tokio::pin!(rebind);
    assert!(matches!(futures_util::poll!(&mut rebind), Poll::Pending));
    finish.send(()).unwrap();
    assert_eq!(
        refresh.await.unwrap().unwrap().metadata["access_token"],
        "after"
    );
    assert!(rebind.await.unwrap());
    assert_eq!(authority.auth_dir(), new);
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(old.join("selected.json")).unwrap())
            .unwrap()["access_token"],
        "after"
    );
    assert!(!new.join("selected.json").exists());
    assert!(files.scan().unwrap());
    assert!(files.snapshot().is_empty());
    files
        .save_authoritative("next.json", &json!({"type":"codex","access_token":"next"}))
        .await
        .unwrap();
    assert_eq!(files.snapshot()[0].file_name.as_ref(), "next.json");
    assert!(new.join("next.json").is_file());
}

#[tokio::test]
async fn remote_mirror_remains_the_credential_directory() {
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(
        S3Store::new(
            S3Config {
                endpoint: "https://example.invalid".into(),
                bucket: "credentials".into(),
                access_key: "access".into(),
                secret_key: "secret".into(),
                region: "us-east-1".into(),
                prefix: String::new(),
                path_style: true,
                local_path: root.path().join("mirror"),
            },
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        )
        .unwrap(),
    );
    let authority = Arc::new(Authority::S3(store));
    let files = Credentials::open_with_authority(authority.clone()).unwrap();
    let mirror = authority.auth_dir();
    let configured = root.path().join("configured");
    assert!(
        !files
            .rebind_directory(configured.to_str().unwrap())
            .await
            .unwrap()
    );
    std::fs::write(
        mirror.join("mirrored.json"),
        json!({"type":"codex","access_token":"mirror"}).to_string(),
    )
    .unwrap();
    assert!(files.scan().unwrap());
    assert_eq!(files.directory(), mirror);
    assert_eq!(authority.auth_dir(), mirror);
    assert_eq!(files.snapshot()[0].file_name.as_ref(), "mirrored.json");
    assert!(!configured.exists());
}

#[test]
fn cleared_auth_directory_reloads_default_without_changing_empty_startup_authority() {
    const CHILD: &str = "OXY_AUTH_DIRECTORY_DEFAULT_TEST";
    if std::env::var_os(CHILD).is_none() {
        let home = tempfile::tempdir().unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "cleared_auth_directory_reloads_default_without_changing_empty_startup_authority",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("HOME", home.path())
            .env("USERPROFILE", home.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let root = tempfile::tempdir().unwrap();
        let supplied = root.path().join("supplied");
        let explicit = root.path().join("explicit");
        let default =
            std::path::PathBuf::from(std::env::var_os("HOME").unwrap()).join(".cli-proxy-api");
        std::fs::create_dir_all(&explicit).unwrap();
        std::fs::create_dir_all(&default).unwrap();
        std::fs::write(
            explicit.join("explicit.json"),
            json!({"type":"codex","access_token":"explicit"}).to_string(),
        )
        .unwrap();
        std::fs::write(
            default.join("default.json"),
            json!({"type":"codex","access_token":"default"}).to_string(),
        )
        .unwrap();
        let path = root.path().join("config.yaml");
        let mut document = json!({"config-version":8,"server":{"port":8317},"requests":{"proxy-url":"http://127.0.0.1:0"}});
        let bytes = serde_json::to_vec(&document).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        let app = Application::open(
            Config::parse_yaml(&bytes).unwrap(),
            BackendConfig::Local {
                auth_dir: supplied.clone(),
                config_path: path,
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
        assert_eq!(app.authority.as_ref().unwrap().auth_dir(), supplied);
        document["server"]["debug"] = json!(true);
        app.management_commit_config(None, &serde_json::to_vec(&document).unwrap())
            .await
            .unwrap();
        app.reload().await.unwrap();
        assert_eq!(app.authority.as_ref().unwrap().auth_dir(), supplied);
        for cleared in [json!({"auth-dir":""}), json!({})] {
            document["oauth"] = json!({"auth-dir":explicit});
            app.management_commit_config(None, &serde_json::to_vec(&document).unwrap())
                .await
                .unwrap();
            app.reload().await.unwrap();
            assert!(app.scheduler.credential("explicit.json").is_some());
            assert!(app.scheduler.credential("default.json").is_none());
            document["oauth"] = cleared;
            app.management_commit_config(None, &serde_json::to_vec(&document).unwrap())
                .await
                .unwrap();
            app.reload().await.unwrap();
            assert_eq!(app.authority.as_ref().unwrap().auth_dir(), default);
            assert_eq!(app.credentials.as_ref().unwrap().directory(), default);
            assert!(app.scheduler.credential("explicit.json").is_none());
            assert!(app.scheduler.credential("default.json").is_some());
        }
        app.credentials
            .as_ref()
            .unwrap()
            .save_authoritative(
                "saved.json",
                &json!({"type":"codex","access_token":"saved"}),
            )
            .await
            .unwrap();
        assert!(default.join("saved.json").is_file());
        assert!(!explicit.join("saved.json").exists());
        app.shutdown().await.unwrap();
    });
}
