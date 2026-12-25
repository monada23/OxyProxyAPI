use axum::{
    Router,
    body::{Body, to_bytes},
};
use http::{Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{AttemptOutcome, CredentialLease, CredentialSnapshot, SelectionRequest},
    http::{
        legacy::{LegacyOperation, ReadOperations},
        public::{auxiliary, inference, state::PublicState},
    },
    plugin::{HostDispatcher, NativePlugin, adapters::PluginAdapter},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
    },
    scheduler::SchedulerConfig,
};
use serde_json::{Value, json};
use std::{
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const ALL: &[&str] = &[
    "muse-native",
    "muse-other",
    "public",
    "team/muse-native",
    "team/muse-other",
    "team/public",
];
const OTHER: &[&str] = &["muse-other", "team/muse-other"];

struct Fixture {
    app: Arc<Application>,
    router: Router,
    directory: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let auth_dir = directory.path().join("auth");
        std::fs::create_dir(&auth_dir).unwrap();
        std::fs::write(
            auth_dir.join("meta.json"),
            serde_json::to_vec(&json!({
                "type":"meta", "api_key":"fixture-key", "prefix":"team"
            }))
            .unwrap(),
        )
        .unwrap();
        let catalog_path = directory.path().join("models.json");
        std::fs::write(
            &catalog_path,
            r#"{"meta":[{"id":"muse-native","object":"model","owned_by":"meta","type":"meta"},{"id":"muse-other","object":"model","owned_by":"meta","type":"meta"}]}"#,
        )
        .unwrap();
        let bytes = serde_json::to_vec(&json!({
            "port":8317, "auth-dir":auth_dir, "api-keys":["catalog-key"], "proxy-url":"http://127.0.0.1:1",
            "models":{"catalog":catalog_path},
            "oauth-model-alias":{"meta":[{"name":"muse-native", "alias":"public", "fork":true}]}
        })).unwrap();
        let config_path = directory.path().join("config.yaml");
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
                log_directory: Some(directory.path().join("logs")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        ReadOperations::new(app.clone())
            .handle(
                LegacyOperation::RefreshModelDefinitions,
                Request::post("/v8/management/models/refresh")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let state = Arc::new(PublicState {
            coordinator: app.coordinator.clone(),
            logger: app.logger.clone(),
            config: app.config.clone(),
            catalogs: app.catalogs.clone(),
            home: None,
            plugins: app.plugins.clone(),
        });
        let router =
            inference::routes(state.clone()).merge(auxiliary::routes(state, app.tunnel.clone()));
        Self {
            app,
            router,
            directory,
        }
    }

    fn lease(&self, model: &str, now: Instant) -> CredentialLease {
        self.app
            .scheduler
            .acquire(
                &SelectionRequest {
                    provider: "meta".into(),
                    model: model.into(),
                    pinned: Some("meta.json".into()),
                    ..Default::default()
                },
                now,
            )
            .unwrap()
    }

    async fn catalogs(&self, expected: &[&str]) {
        for path in ["/v1/models", "/muse-code/models"] {
            let response = self
                .router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .header("authorization", "Bearer catalog-key")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
            let value: Value = serde_json::from_slice(&body).unwrap();
            let mut ids: Vec<_> = value["data"]
                .as_array()
                .unwrap()
                .iter()
                .map(|model| model["id"].as_str().unwrap())
                .collect();
            ids.sort_unstable();
            assert_eq!(ids, expected, "{path}: {value}");
        }
    }
}

fn unsupported() -> AttemptOutcome {
    AttemptOutcome {
        status: Some(404),
        retry_after: Some(Duration::from_secs(300)),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_lists_forward_frontend_identity_to_plugins() {
    let fixture = Fixture::new().await;
    let library = fixture.directory.path().join(if cfg!(target_os = "macos") {
        "catalog-auth.dylib"
    } else {
        "catalog-auth.so"
    });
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
    let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
    let dispatcher: Arc<HostDispatcher> = Arc::new(move |context, method, bytes| {
        assert_eq!(method, "host.log");
        let payload: Value = serde_json::from_slice(bytes).unwrap();
        sender.send((payload, context.request_context)).unwrap();
        Ok(br#"{"ok":true,"result":null}"#.to_vec())
    });
    let native = NativePlugin::load("catalog-plugin", &library, dispatcher).unwrap();
    native
        .rpc::<Value>(
            CancellationToken::new(),
            "fixture.configure_stream",
            &json!({"capture":11}),
        )
        .await
        .unwrap();
    let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
        .await
        .unwrap();
    *fixture.app.plugins.write().unwrap() = Arc::from([adapter]);
    for path in [
        "/v1/models",
        "/v1beta/models",
        "/v1/models/muse-native",
        "/v1beta/models/muse-native",
    ] {
        let response = fixture
            .router
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        let (completion, _) = events.recv().await.unwrap();
        let metadata = &completion["Metadata"];
        assert_eq!(
            metadata["access_provider"],
            "plugin:catalog-plugin:catalog-auth"
        );
        assert_eq!(
            metadata["frontend_auth_metadata"],
            json!({"source":"query-key","team":"alpha"})
        );
        assert!(
            metadata["caller_scope"]
                .as_str()
                .is_some_and(|scope| !scope.is_empty())
        );
    }
    native.shutdown();
}

#[tokio::test]
async fn accepted_model_failures_hide_aliases_and_prefixes_in_both_catalogs_until_success_or_reset()
{
    let fixture = Fixture::new().await;
    fixture.catalogs(ALL).await;
    let now = Instant::now();
    fixture
        .app
        .scheduler
        .complete_at(fixture.lease("team/public(high)", now), unsupported(), now);
    fixture.catalogs(OTHER).await;

    // An unrelated publication replaces the registry epoch but retains live cooldowns.
    let path = fixture.directory.path().join("config.yaml");
    let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    config["debug"] = json!(true);
    std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    fixture.app.reload().await.unwrap();
    fixture.catalogs(OTHER).await;

    assert!(
        fixture
            .app
            .scheduler
            .reset_cooldown("meta.json", Some("muse-native"))
    );
    fixture.catalogs(ALL).await;
    let stale_success = fixture.lease("muse-native", now);
    fixture
        .app
        .scheduler
        .complete_at(fixture.lease("team/public", now), unsupported(), now);
    fixture.app.scheduler.complete_at(
        stale_success,
        AttemptOutcome {
            success: true,
            ..Default::default()
        },
        now,
    );
    fixture.catalogs(OTHER).await;
    let recovered = now + Duration::from_secs(301);
    let lease = fixture.lease("muse-native", recovered);
    fixture.app.scheduler.complete_at(
        lease,
        AttemptOutcome {
            success: true,
            ..Default::default()
        },
        recovered,
    );
    fixture.catalogs(ALL).await;
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn management_cooldown_reset_restores_public_model_availability() {
    use oxyproxy_api::http::legacy::{LegacyOperation, auth_operations::AuthOperations};
    let fixture = Fixture::new().await;
    let operations = AuthOperations::new(fixture.app.clone());
    let credential = fixture.app.scheduler.credential("meta.json").unwrap();
    for credential_scoped in [false, true] {
        let now = Instant::now();
        fixture.app.scheduler.complete_at(
            fixture.lease("public", now),
            AttemptOutcome {
                status: Some(503),
                credential_scoped,
                retry_after: Some(Duration::from_secs(300)),
                ..Default::default()
            },
            now,
        );
        let response = operations
            .handle(
                LegacyOperation::ResetQuota,
                Request::post("/v8/management/routing/cooldown/reset")
                    .body(Body::from(
                        json!({"auth_index":credential.auth_index}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        fixture.catalogs(ALL).await;
    }
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn bounded_suspensions_expire_without_another_completion_or_registry_write() {
    let fixture = Fixture::new().await;
    let expired = Instant::now() - Duration::from_secs(301);
    fixture
        .app
        .scheduler
        .complete_at(fixture.lease("public", expired), unsupported(), expired);
    let generation = fixture.app.registry.generation();
    assert_eq!(
        fixture
            .app
            .registry
            .available(&Default::default(), expired)
            .len(),
        OTHER.len()
    );
    fixture.catalogs(ALL).await;
    assert_eq!(fixture.app.registry.generation(), generation);
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn quota_only_models_remain_visible_but_nonquota_shadows_hide_until_their_own_expiry() {
    let fixture = Fixture::new().await;
    let now = Instant::now();
    let nonquota = fixture.lease("public", now);
    let quota = fixture.lease("public", now);
    fixture
        .app
        .scheduler
        .complete_at(nonquota, unsupported(), now);
    fixture.app.scheduler.complete_at(
        quota,
        AttemptOutcome {
            status: Some(429),
            retry_after: Some(Duration::from_secs(600)),
            ..Default::default()
        },
        now,
    );
    fixture.catalogs(OTHER).await;
    assert_eq!(
        fixture
            .app
            .registry
            .available(&Default::default(), now + Duration::from_secs(301))
            .len(),
        ALL.len()
    );
    fixture.app.scheduler.reset_cooldown("meta.json", None);
    for credential_scoped in [false, true] {
        fixture.app.scheduler.complete_at(
            fixture.lease("public", now),
            AttemptOutcome {
                status: Some(429),
                credential_scoped,
                retry_after: Some(Duration::from_secs(600)),
                ..Default::default()
            },
            now,
        );
        fixture.catalogs(ALL).await;
        fixture.app.scheduler.reset_cooldown("meta.json", None);
    }
    // A recovered non-quota shadow must still count as quota, not as a ready route.
    let original = fixture.app.scheduler.credential("meta.json").unwrap();
    let (_, models) = fixture
        .app
        .registry
        .models_for_credential("meta.json")
        .unwrap();
    fixture
        .app
        .scheduler
        .register(Arc::new(CredentialSnapshot {
            id: "alternate".into(),
            registration_epoch: 0,
            ..(*original).clone()
        }))
        .unwrap();
    fixture
        .app
        .registry
        .register("alternate".into(), "meta".into(), models);
    let past = now - Duration::from_secs(301);
    let nonquota = fixture.lease("public", past);
    let quota = fixture.lease("public", past);
    fixture
        .app
        .scheduler
        .complete_at(nonquota, unsupported(), past);
    fixture.app.scheduler.complete_at(
        quota,
        AttemptOutcome {
            status: Some(429),
            retry_after: Some(Duration::from_secs(600)),
            ..Default::default()
        },
        past,
    );
    let alternate = fixture
        .app
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "meta".into(),
                model: "public".into(),
                pinned: Some("alternate".into()),
                ..Default::default()
            },
            past,
        )
        .unwrap();
    fixture.app.scheduler.complete_at(
        alternate,
        AttemptOutcome {
            retry_after: Some(Duration::from_secs(600)),
            ..unsupported()
        },
        past,
    );
    fixture.catalogs(OTHER).await;
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn cooling_configuration_and_ignored_outcomes_do_not_remove_models() {
    let fixture = Fixture::new().await;
    let now = Instant::now();
    for outcome in [
        AttemptOutcome {
            request_scoped: true,
            ..unsupported()
        },
        AttemptOutcome {
            stream_truncated: true,
            ..unsupported()
        },
        AttemptOutcome {
            count_tokens: true,
            ..unsupported()
        },
        AttemptOutcome {
            error_code: Some("request_canceled".into()),
            retry_after: None,
            ..unsupported()
        },
    ] {
        fixture
            .app
            .scheduler
            .complete_at(fixture.lease("public", now), outcome, now);
        fixture.catalogs(ALL).await;
    }
    fixture
        .app
        .scheduler
        .complete_at(fixture.lease("public", now), unsupported(), now);
    fixture.catalogs(OTHER).await;
    fixture.app.scheduler.configure(SchedulerConfig {
        disable_cooling: true,
        ..Default::default()
    });
    fixture.catalogs(ALL).await;
    fixture
        .app
        .scheduler
        .complete_at(fixture.lease("public", now), unsupported(), now);
    fixture.catalogs(ALL).await;
    fixture.app.scheduler.complete_at(
        fixture.lease("public", now),
        AttemptOutcome {
            error_code: Some("force_cooldown".into()),
            ..unsupported()
        },
        now,
    );
    fixture.catalogs(OTHER).await;
    fixture.app.scheduler.reset_cooldown("meta.json", None);
    let credential = fixture.app.scheduler.credential("meta.json").unwrap();
    let mut overridden = (*credential).clone();
    overridden
        .metadata
        .insert("disable_cooling".into(), json!(false));
    fixture
        .app
        .scheduler
        .register(Arc::new(overridden.clone()))
        .unwrap();
    fixture
        .app
        .scheduler
        .complete_at(fixture.lease("public", now), unsupported(), now);
    fixture.catalogs(OTHER).await;
    overridden
        .metadata
        .insert("disable_cooling".into(), json!(true));
    fixture
        .app
        .scheduler
        .register(Arc::new(overridden))
        .unwrap();
    fixture.app.scheduler.configure(SchedulerConfig::default());
    fixture.catalogs(ALL).await;
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn credential_failures_project_every_route_and_other_ready_credentials_keep_models_visible() {
    let fixture = Fixture::new().await;
    let now = Instant::now();
    for status in [401, 403, 503] {
        fixture.app.scheduler.complete_at(
            fixture.lease("public", now),
            AttemptOutcome {
                status: Some(status),
                credential_scoped: true,
                ..Default::default()
            },
            now,
        );
        fixture.catalogs(&[]).await;
        fixture.app.scheduler.reset_cooldown("meta.json", None);
    }
    let original = fixture.app.scheduler.credential("meta.json").unwrap();
    let (_, models) = fixture
        .app
        .registry
        .models_for_credential("meta.json")
        .unwrap();
    let alternate = fixture
        .app
        .scheduler
        .register(Arc::new(CredentialSnapshot {
            id: "alternate".into(),
            registration_epoch: 0,
            ..(*original).clone()
        }))
        .unwrap();
    fixture
        .app
        .registry
        .register(alternate.id.clone(), alternate.provider.clone(), models);
    fixture
        .app
        .scheduler
        .complete_at(fixture.lease("public", now), unsupported(), now);
    fixture.catalogs(ALL).await;
    fixture.app.scheduler.complete_at(
        fixture
            .app
            .scheduler
            .acquire(
                &SelectionRequest {
                    provider: "meta".into(),
                    model: "public".into(),
                    pinned: Some(alternate.id.clone()),
                    ..Default::default()
                },
                now,
            )
            .unwrap(),
        AttemptOutcome {
            status: Some(429),
            ..Default::default()
        },
        now,
    );
    fixture.catalogs(OTHER).await;
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn stale_credential_versions_and_registration_epochs_never_mutate_catalogs() {
    let fixture = Fixture::new().await;
    let now = Instant::now();
    for new_epoch in [false, true] {
        let stale_failure = fixture.lease("public", now);
        let stale_success = fixture.lease("public", now);
        let old = fixture.app.scheduler.credential("meta.json").unwrap();
        if new_epoch {
            fixture.app.scheduler.remove("meta.json");
            let (_, models) = fixture
                .app
                .registry
                .models_for_credential("meta.json")
                .unwrap();
            fixture.app.registry.unregister("meta.json");
            fixture
                .app
                .registry
                .register(old.id.clone(), old.provider.clone(), models);
        }
        fixture
            .app
            .scheduler
            .register(Arc::new(CredentialSnapshot {
                registration_epoch: if new_epoch { 0 } else { old.registration_epoch },
                credential_version: old.credential_version + 1,
                ..(*old).clone()
            }))
            .unwrap();
        let generation = fixture.app.registry.generation();
        fixture
            .app
            .scheduler
            .complete_at(stale_failure, unsupported(), now);
        assert_eq!(fixture.app.registry.generation(), generation);
        fixture.catalogs(ALL).await;
        fixture
            .app
            .scheduler
            .complete_at(fixture.lease("public", now), unsupported(), now);
        let generation = fixture.app.registry.generation();
        fixture.app.scheduler.complete_at(
            stale_success,
            AttemptOutcome {
                success: true,
                ..Default::default()
            },
            now,
        );
        assert_eq!(fixture.app.registry.generation(), generation);
        fixture.catalogs(OTHER).await;
        fixture.app.scheduler.reset_cooldown("meta.json", None);
    }
    fixture.app.shutdown().await.unwrap();
}

#[tokio::test]
async fn persisted_cooldowns_reach_catalogs_and_quota_only_restore_stays_visible() {
    let source = Fixture::new().await;
    let now = Instant::now();
    source
        .app
        .scheduler
        .complete_at(source.lease("public", now), unsupported(), now);
    let records = source.app.scheduler.cooldown_state(now, chrono::Utc::now());
    let restored = Fixture::new().await;
    restored
        .app
        .scheduler
        .restore_cooldown_state(&records, now, chrono::Utc::now())
        .unwrap();
    restored.catalogs(OTHER).await;
    restored.app.scheduler.reset_cooldown("meta.json", None);
    source.app.scheduler.reset_cooldown("meta.json", None);
    source.app.scheduler.complete_at(
        source.lease("muse-native", now),
        AttemptOutcome {
            status: Some(429),
            retry_after: Some(Duration::from_secs(600)),
            ..Default::default()
        },
        now,
    );
    restored
        .app
        .scheduler
        .restore_cooldowns(&source.app.scheduler.cooldowns(now), now);
    restored.catalogs(ALL).await;
    source.app.shutdown().await.unwrap();
    restored.app.shutdown().await.unwrap();
}
