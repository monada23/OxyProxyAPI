//! Concrete application ownership, independent of listeners and HTTP adapters.
//! MIT: assembly behavior follows CLIProxyAPI at core::UPSTREAM_REVISION.
pub mod auth_management;
mod config_management;
mod inflight;
mod plugin_management;
mod read_management;
mod relay_integration;
#[cfg(all(test, unix))]
#[path = "../../tests/fixtures/compat/home_plugins/retained_lifecycle_test.rs"]
mod retained_lifecycle_tests;
use crate::{
    config::{Config, ConfigManager},
    core::coordinator::Coordinator,
    core::{CredentialSnapshot, ProviderId},
    home::{
        HomeClient, HomeConfig,
        lifecycle::{DrainMode, HomeRuntime},
    },
    logging::{AppLogger, HomeAppForwarder, Logger, LoggingConfig, resolve_log_directory},
    plugin::{
        ConfigService, HostServices,
        adapters::PluginAdapter,
        kv::KvService,
        stream::{StreamBridge, StreamRegistry},
    },
    providers::{self, ProviderExecutor},
    registry::{
        ModelInfo, ModelRegistry, ThinkingSupport,
        catalog::{Catalogs, Models},
    },
    runtime::{
        Result, RuntimeError, RuntimeTasks,
        backends::{Authority, BackendConfig},
        credentials::{self, Credentials},
        kv::{KvLifecycle, resolve_configured_path},
        wsrelay,
    },
    scheduler::{AffinityConfig, RebindPolicy, RetryConfig, Scheduler, SchedulerConfig, Strategy},
    translate::common::signature::SignatureCache,
    transport::{TlsConfig, Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{sync::Mutex as AsyncMutex, task::JoinSet};
use tokio_util::sync::CancellationToken;

pub struct ApplicationOptions {
    pub seed: Option<Vec<u8>>,
    pub optional_config: bool,
    pub transport: TransportConfig,
    pub backend_tls: TlsConfig,
    /// Already enrolled Home connection settings; no local authority is opened.
    pub home: Option<HomeConfig>,
    pub home_initial_config: Option<bytes::Bytes>,
    pub bootstrap_plugins: Option<Arc<super::process::bootstrap::BootstrapPlugins>>,
    pub local_model: bool,
    pub watch_interval: Duration,
    pub shutdown_timeout: Duration,
    pub log_directory: Option<PathBuf>,
    pub writable_path: Option<PathBuf>,
}
impl Default for ApplicationOptions {
    fn default() -> Self {
        Self {
            seed: None,
            optional_config: false,
            transport: TransportConfig::default(),
            backend_tls: TlsConfig::default(),
            home: None,
            home_initial_config: None,
            bootstrap_plugins: None,
            local_model: false,
            watch_interval: Duration::from_secs(1),
            shutdown_timeout: Duration::from_secs(30),
            log_directory: None,
            writable_path: None,
        }
    }
}

#[derive(Clone)]
struct LoadedPlugin {
    adapter: Arc<PluginAdapter>,
    _bridge: Arc<StreamBridge>,
    services: Arc<HostServices>,
    path: PathBuf,
    library_digest: [u8; 32],
    config: Value,
    priority: i64,
    needs_recovery: bool,
    home: Option<Arc<HomeClient>>,
    provider: String,
    auth_providers: Vec<ProviderId>,
    multi_auth_portal: bool,
    models: BTreeMap<String, Models>,
    management: Option<Arc<crate::http::legacy::plugin_http::ManagementRegistration>>,
}

impl LoadedPlugin {
    async fn register_management(&mut self, cancellation: CancellationToken) {
        self.management = if self.home.is_some() {
            Some(Arc::default())
        } else {
            crate::http::legacy::plugin_http::ManagementRegistration::register(
                &self.adapter,
                cancellation,
            )
            .await
            .map(Arc::new)
        };
    }

    fn allows_static_models(&self) -> bool {
        let caps = &self.adapter.registration.capabilities;
        if caps["executor"] != true {
            return true;
        }
        match caps["executor_model_scope"].as_str() {
            Some("static") => true,
            Some("oauth") => false,
            _ => caps["auth_provider"] != true,
        }
    }

    fn allows_oauth_models(&self) -> bool {
        self.adapter.registration.capabilities["executor"] != true
            || self.adapter.registration.capabilities["executor_model_scope"].as_str()
                != Some("static")
    }

    fn executor_providers(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.provider.as_str())
            .filter(|provider| !provider.is_empty())
            .chain(
                self.auth_providers
                    .iter()
                    .filter(|id| {
                        !self.provider.is_empty()
                            && self.allows_oauth_models()
                            && id.as_ref() != self.provider
                    })
                    .map(AsRef::as_ref),
            )
    }
}
struct PluginStaging(Vec<crate::plugin::NativePlugin>);
impl Drop for PluginStaging {
    fn drop(&mut self) {
        for plugin in &self.0 {
            plugin.shutdown();
        }
    }
}
#[derive(Default)]
struct HomePluginState {
    sync: super::home_plugins::HomePlugins,
    pending: Option<PendingHomePlugins>,
}
struct PendingHomePlugins {
    config: Arc<Config>,
    work: super::home_plugins::Work,
    published: bool,
    next_task: usize,
}
#[derive(Default)]
struct Publication {
    credentials: BTreeMap<Arc<str>, Arc<CredentialSnapshot>>,
    epochs: BTreeMap<Arc<str>, u64>,
    executors: BTreeSet<ProviderId>,
    loaded: Vec<LoadedPlugin>,
    plugin_static_models: BTreeMap<String, Models>,
    plugin_executor_models: BTreeMap<Arc<str>, Models>,
    plugin_model_catalogs: BTreeMap<String, Models>,
    retired: Vec<LoadedPlugin>,
    detached_plugins: BTreeMap<String, (PathBuf, [u8; 32])>,
    pending_plugin_cleanup: BTreeMap<String, crate::plugin::NativePlugin>,
    plugin_cleanup_done: bool,
    revision: u64,
    source_config: Option<Arc<Config>>,
    source_credentials: Vec<CredentialSnapshot>,
    source_credential_files: BTreeMap<PathBuf, Option<[u8; 32]>>,
    home: Option<Arc<HomeClient>>,
    catalog_sources: BTreeMap<&'static str, (String, CancellationToken)>,
    pending_catalog_providers: BTreeSet<String>,
}

/// The caller stops accepting requests before shutdown. Handles remain reusable by
/// management and protocol adapters; none of them owns a listener or a second runtime.
pub struct Application {
    pub config_manager: Option<Arc<ConfigManager>>,
    pub config: Arc<RwLock<Arc<Config>>>,
    management_config: RwLock<Option<Arc<Config>>>,
    pub authority: Option<Arc<Authority>>,
    pub credentials: Option<Arc<Credentials>>,
    pub catalogs: Arc<Catalogs>,
    pub registry: Arc<ModelRegistry>,
    pub scheduler: Arc<Scheduler>,
    pub coordinator: Arc<Coordinator>,
    pub transport: Arc<Transport>,
    pub(crate) stream_registry: Arc<StreamRegistry>,
    pub logger: Arc<Logger>,
    pub app_logger: Arc<AppLogger>,
    pub tasks: Arc<RuntimeTasks>,
    pub plugins: Arc<RwLock<Arc<[Arc<PluginAdapter>]>>>,
    pub home: Option<Arc<HomeRuntime>>,
    pub relay: Arc<wsrelay::Manager>,
    pub tunnel: Arc<super::tunnel::Hub>,
    kv_lifecycle: Arc<KvLifecycle>,
    home_plugins: AsyncMutex<HomePluginState>,
    signatures: Arc<SignatureCache>,
    codex_sessions: Arc<providers::codex::SessionStore>,
    copilot_continuation: Arc<providers::copilot::ContinuationState>,
    publication: AsyncMutex<Publication>,
    management_plugin_snapshot: RwLock<Vec<LoadedPlugin>>,
    host_auth_save: AsyncMutex<()>,
    host_auth_revision: std::sync::atomic::AtomicU64,
    plugin_apply_stop: CancellationToken,
    workers: Mutex<JoinSet<Result<()>>>,
    pub(crate) stop: CancellationToken,
    closing: AtomicBool,
    shutdown: AsyncMutex<Option<std::result::Result<(), String>>>,
    reload_gate: AsyncMutex<()>,
    management_config_gate: AsyncMutex<()>,
    catalog_refresh: AsyncMutex<()>,
    catalog_changed: Arc<tokio::sync::Notify>,
    persistence_changed: Arc<tokio::sync::Notify>,
    pub(crate) config_changed: Arc<tokio::sync::Notify>,
    bootstrap_plugins: Mutex<Option<Arc<super::process::bootstrap::BootstrapPlugins>>>,
    xai: Mutex<std::sync::Weak<providers::xai::XaiProvider>>,
    options: ApplicationOptions,
    node_config: Arc<Config>,
}
impl Application {
    pub async fn from_environment(
        config: Config,
        config_path: PathBuf,
        options: ApplicationOptions,
    ) -> Result<Arc<Self>> {
        let backend = BackendConfig::from_environment(
            options.home.is_some()
                || config.value.pointer("/home/enabled") == Some(&Value::Bool(true)),
            resolve_auth_dir(config.auth_dir())?,
            config_path,
        );
        Self::open(config, backend, options).await
    }

    pub async fn open(
        mut config: Config,
        backend: BackendConfig,
        mut options: ApplicationOptions,
    ) -> Result<Arc<Self>> {
        if options.watch_interval.is_zero() || options.shutdown_timeout.is_zero() {
            return Err(RuntimeError::Invalid(
                "runtime intervals must be positive".into(),
            ));
        }
        if matches!(backend, BackendConfig::Home) != options.home.is_some() {
            return Err(RuntimeError::Invalid(
                "Home backend requires enrolled Home options, and no local backend".into(),
            ));
        }
        if options.home_initial_config.is_some() && options.home.is_none() {
            return Err(RuntimeError::Invalid(
                "initial Home config requires enrolled Home settings".into(),
            ));
        }
        let node_config = Arc::new(config.clone());
        let transport = Arc::new(Transport::new(options.transport.clone()).map_err(invalid)?);
        let initial_home = options
            .home
            .clone()
            .map(|settings| HomeClient::new(settings, transport.clone()));
        let authority = Authority::open_optional(
            backend,
            transport.clone(),
            options.backend_tls.clone(),
            options.seed.as_deref(),
            options.optional_config,
        )
        .await?
        .map(Arc::new);
        let config_manager = if let Some(authority) = &authority {
            config = authority
                .load_config(options.optional_config)?
                .ok_or_else(|| {
                    RuntimeError::Invalid(
                        "backend is in standby without a valid configuration".into(),
                    )
                })?;
            Some(Arc::new(
                ConfigManager::open(authority.config_path()).map_err(invalid)?,
            ))
        } else {
            None
        };
        if let Some(home) = &initial_home {
            let raw = match options.home_initial_config.take() {
                Some(bytes) => bytes,
                None => home
                    .get_config(&CancellationToken::new())
                    .await
                    .map_err(invalid)?,
            };
            config = home_overlay(&node_config, &raw)?;
        }
        let credentials = authority
            .as_ref()
            .map(|authority| Credentials::open_with_authority(authority.clone()).map(Arc::new))
            .transpose()?;
        let kv_lifecycle = Arc::new(KvLifecycle::new());
        let catalogs = Arc::new(Catalogs::embedded().map_err(invalid)?);
        let registry = Arc::new(ModelRegistry::default());
        let scheduler = Arc::new(Scheduler::with_registry(
            scheduler_config(&config.value),
            registry.clone(),
        ));
        let tasks = Arc::new(RuntimeTasks::default());
        let current_config = Arc::new(config);
        let coordinator = Arc::new(Coordinator::new(
            current_config.clone(),
            scheduler.clone(),
            registry.clone(),
            tasks.clone(),
        ));
        if let Some(credentials) = &credentials {
            coordinator.set_credentials(credentials.clone());
        }
        let home = initial_home
            .as_ref()
            .map(|client| Arc::new(HomeRuntime::new(client.clone())));
        let directory = options.log_directory.clone().unwrap_or_else(|| {
            resolve_log_directory(
                options.writable_path.as_deref(),
                authority
                    .as_ref()
                    .map(|authority| authority.auth_dir())
                    .unwrap_or_else(|| PathBuf::from("."))
                    .as_path(),
            )
        });
        let logger = Arc::new(Logger::new(logging_config(
            &current_config.value,
            directory.clone(),
        )));
        logger.set_home(initial_home.clone());
        let forwarder = HomeAppForwarder::start(0);
        if let Some(client) = &initial_home {
            forwarder.bind(client.clone());
        }
        let app_logger = Arc::new(AppLogger::new(
            directory,
            initial_home.is_none() && boolean(&current_config.value, "logging-to-file"),
            unsigned(&current_config.value, "logs-max-total-size-mb"),
            forwarder,
        )?);
        let bootstrap_plugins = options.bootstrap_plugins.take();
        let stream_registry = bootstrap_plugins
            .as_ref()
            .map(|bootstrap| bootstrap.stream_registry())
            .unwrap_or_else(StreamRegistry::new);
        let app = Arc::new_cyclic(|weak| Self {
            config_manager,
            config: Arc::new(RwLock::new(current_config.clone())),
            management_config: RwLock::new(None),
            authority,
            credentials,
            catalogs,
            registry,
            scheduler,
            coordinator,
            transport,
            stream_registry: stream_registry.clone(),
            logger,
            app_logger,
            tasks,
            plugins: Arc::new(RwLock::new(Arc::from([]))),
            home,
            relay: wsrelay::Manager::new(Self::relay_options(weak.clone())),
            tunnel: super::tunnel::Hub::new(),
            kv_lifecycle,
            signatures: Arc::new(SignatureCache::default()),
            codex_sessions: Arc::new(providers::codex::SessionStore::default()),
            copilot_continuation: Arc::new(providers::copilot::ContinuationState::default()),
            home_plugins: AsyncMutex::new(HomePluginState::default()),
            publication: AsyncMutex::new(Publication::default()),
            management_plugin_snapshot: RwLock::new(Vec::new()),
            host_auth_save: AsyncMutex::new(()),
            host_auth_revision: std::sync::atomic::AtomicU64::new(0),
            plugin_apply_stop: CancellationToken::new(),
            workers: Mutex::new(JoinSet::new()),
            stop: CancellationToken::new(),
            closing: AtomicBool::new(false),
            shutdown: AsyncMutex::new(None),
            reload_gate: AsyncMutex::new(()),
            management_config_gate: AsyncMutex::new(()),
            catalog_refresh: AsyncMutex::new(()),
            catalog_changed: Arc::new(tokio::sync::Notify::new()),
            persistence_changed: Arc::new(tokio::sync::Notify::new()),
            config_changed: Arc::new(tokio::sync::Notify::new()),
            bootstrap_plugins: Mutex::new(bootstrap_plugins),
            xai: Mutex::new(std::sync::Weak::new()),
            options,
            node_config,
        });
        crate::logging::tracing::bind_process_tracing(app.app_logger.clone(), app.config.clone());
        if let Some(credentials) = &app.credentials {
            let app = Arc::downgrade(&app);
            credentials.bind_host_save(Arc::new(move |name, value| {
                let app = app.clone();
                Box::pin(async move {
                    let app = app
                        .upgrade()
                        .ok_or_else(|| invalid("application is shutting down"))?;
                    app.save_host_auth_runtime(&name, &value).await
                })
            }));
        }
        // The coordinator owns final capture completion, including disconnected streams.
        app.coordinator.set_logger(app.logger.clone());
        let publication = if let Some(home) = initial_home {
            app.apply_home(home, current_config).await
        } else {
            app.publish(current_config).await
        };
        if let Err(error) = publication {
            let _ = app.shutdown().await;
            return Err(error);
        }
        let restore = async {
            if boolean(
                &app.config.read().unwrap_or_else(|e| e.into_inner()).value,
                "save-cooldown-status",
            ) {
                if let Some(authority) = &app.authority {
                    let records = authority.load_cooldown_state().await?;
                    app.scheduler.restore_cooldown_state(
                        &records,
                        Instant::now(),
                        chrono::Utc::now(),
                    )?;
                }
            }
            Result::<()>::Ok(())
        }
        .await;
        if let Err(error) = restore {
            let _ = app.shutdown().await;
            return Err(error);
        }
        app.bootstrap_plugins
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        app.start_workers();
        app.start_model_catalog_updater(app.options.local_model);
        Ok(app)
    }

    pub fn current_home(&self) -> Option<Arc<HomeClient>> {
        self.home
            .as_ref()
            .and_then(|home| home.current())
            .filter(|client| client.heartbeat_ok())
    }

    /// Serve the latest saved management view until runtime publication accepts it.
    pub fn management_config_for(&self, source_hash: &str) -> Arc<Config> {
        let current = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if current.source_hash() == source_hash {
            return current;
        }
        self.management_config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .filter(|pending| pending.source_hash() == source_hash)
            .cloned()
            .unwrap_or(current)
    }

    /// Reload the authoritative backend snapshot, never an alternate state directory.
    pub async fn reload(&self) -> Result<()> {
        let _reload = self.reload_gate.lock().await;
        let config = if let Some(home) = self.current_home() {
            home_overlay(
                &self.node_config,
                &home.get_config(&self.stop).await.map_err(invalid)?,
            )?
        } else if let Some(manager) = &self.config_manager {
            self.persistence_changed.notify_one();
            if let Some(authority @ Authority::Local(_)) = self.authority.as_deref() {
                use sha2::Digest;
                let source_hash = format!(
                    "{:x}",
                    sha2::Sha256::digest(std::fs::read(authority.config_path())?)
                );
                let applied = self.publication.lock().await.source_config.clone();
                match applied.filter(|config| config.source_hash() == source_hash) {
                    Some(config) => (*config).clone(),
                    None => authority
                        .load_config(false)?
                        .ok_or_else(|| RuntimeError::Invalid("configuration is empty".into()))?,
                }
            } else {
                manager.snapshot().map_err(invalid)?.config
            }
        } else {
            return Err(RuntimeError::Storage("Home lifetime is unavailable".into()));
        };
        if let Some(client) = self.current_home() {
            self.apply_home(client, Arc::new(config)).await
        } else {
            self.publish(Arc::new(config)).await
        }
    }

    async fn publish(&self, config: Arc<Config>) -> Result<()> {
        self.publish_with_home(config, self.current_home()).await
    }

    async fn publish_with_home(
        &self,
        config: Arc<Config>,
        home: Option<Arc<HomeClient>>,
    ) -> Result<()> {
        self.publish_runtime(config, home, true).await
    }

    async fn publish_runtime(
        &self,
        config: Arc<Config>,
        home: Option<Arc<HomeClient>>,
        refresh_plugins: bool,
    ) -> Result<()> {
        let source_hash = config.source_hash().to_owned();
        let result = tokio::select! {
            biased;
            _ = self.plugin_apply_stop.cancelled() => Err(invalid("application is shutting down")),
            result = self.stage_runtime(config, home, refresh_plugins) => result,
        };
        if result.is_ok() {
            let mut pending = self
                .management_config
                .write()
                .unwrap_or_else(|error| error.into_inner());
            if pending
                .as_ref()
                .is_some_and(|pending| pending.source_hash() == source_hash)
            {
                *pending = None;
            }
        }
        result
    }

    async fn stage_runtime(
        &self,
        config: Arc<Config>,
        home: Option<Arc<HomeClient>>,
        refresh_plugins: bool,
    ) -> Result<()> {
        let mut state = self.publication.lock().await;
        if self.closing.load(Ordering::Acquire) {
            return Err(RuntimeError::Invalid("application is shutting down".into()));
        }
        if state.source_config.as_deref() != Some(config.as_ref()) {
            state.detached_plugins.clear();
        }
        let mut credentials = if self.authority.is_some() {
            credentials::synthesize_config(&config.value)?
        } else {
            Vec::new()
        };
        let mut source_credential_files = BTreeMap::new();
        if let Some(files) = &self.credentials {
            if config.value["auth-dir"]
                .as_str()
                .is_some_and(|path| !path.trim().is_empty())
                || state.source_config.as_ref().is_some_and(|previous| {
                    previous.value["auth-dir"]
                        .as_str()
                        .is_some_and(|path| !path.trim().is_empty())
                })
            {
                files.rebind_directory(config.auth_dir()).await?;
            }
            files.scan()?;
            credentials.extend(
                files
                    .snapshot()
                    .iter()
                    .map(|credential| (**credential).clone()),
            );
            if home.is_none() && self.home.is_none() {
                source_credential_files = credential_file_fingerprints(&files.directory())?;
            }
        }
        credentials.extend(
            self.relay
                .providers()
                .into_iter()
                .filter_map(|id| credentials::synthesize_relay(&id)),
        );
        let same_home = match (&home, &state.home) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if refresh_plugins
            && same_home
            && state.source_config.as_deref() == Some(config.as_ref())
            && state
                .loaded
                .iter()
                .all(|plugin| plugin.management.is_some())
            && self.management_plugin_sources_current(&state, &config.value)?
            && credentials.len() == state.source_credentials.len()
            && credentials
                .iter()
                .zip(&state.source_credentials)
                .all(|(a, b)| same_credential(a, b))
            && source_credential_files == state.source_credential_files
        {
            return Ok(());
        }
        let source_credentials = credentials.clone();
        let persistent_kv = self.publish_kv(&config, home.is_some())?;
        let native = self.native_executors(&config.value, home.clone(), persistent_kv)?;
        let _scheduler_reload = self.coordinator.begin_plugin_scheduler_reload();
        if refresh_plugins {
            if let Err(error) = self
                .configure_plugins(&mut state, &config.value, home.clone())
                .await
            {
                let accepted = state.source_config.clone();
                let accepted_home = state.home.clone();
                drop(state);
                if let Some(accepted) = accepted {
                    if let Err(recovery) =
                        Box::pin(self.stage_runtime(accepted, accepted_home, false)).await
                    {
                        tracing::warn!(%recovery, "failed to publish retained plugin recovery");
                    }
                }
                return Err(error);
            }
        }
        let host_auth_revision = self.host_auth_revision.load(Ordering::Acquire);
        self.synthesize_plugin_auth_files(&state, &mut credentials, &config.value)
            .await?;
        let mut resolved_models = BTreeMap::new();
        let mut native_models = BTreeSet::new();
        for credential in &mut credentials {
            let timestamps = (credential.created_at, credential.updated_at);
            let models = self
                .plugin_models(&state, credential, &config.value)
                .await?;
            let auth_updated = timestamps != (credential.created_at, credential.updated_at);
            let handled = models.is_some();
            let models = models
                .unwrap_or_else(|| credential_models(&self.catalogs, &config.value, credential));
            if !credential.disabled
                && credential.status.as_ref() != "disabled"
                && native.contains_key(&credential.provider)
            {
                native_models.extend(models.iter().map(|model| model.id.clone()));
            }
            resolved_models.insert(credential.id.clone(), (models, handled, auth_updated));
        }
        let (static_models, selected_models, bindings, model_catalogs) =
            select_plugin_models(&state.loaded, &native, native_models);
        state.plugin_static_models = static_models;
        state.plugin_model_catalogs = model_catalogs;
        let mut static_credentials: BTreeMap<Arc<str>, Models> = BTreeMap::new();
        // Only the selected static executor grants credential-free availability.
        if self.home.is_none() {
            for (plugin, models) in state.loaded.iter().zip(selected_models) {
                if models.is_empty() {
                    continue;
                }
                let mut credential = CredentialSnapshot {
                    id: Arc::from(format!(
                        "plugin:{}:{}:executor",
                        plugin.adapter.native.id(),
                        plugin.provider
                    )),
                    provider: Arc::from(plugin.provider.as_str()),
                    label: Arc::from(plugin.adapter.native.id()),
                    ..Default::default()
                };
                credential.metadata.insert(
                    "models".into(),
                    json!(
                        models
                            .iter()
                            .map(|model| model.id.clone())
                            .collect::<Vec<_>>()
                    ),
                );
                credential.ensure_index();
                static_credentials.insert(credential.id.clone(), models.into());
                credentials.push(credential);
            }
        }
        state.plugin_executor_models = static_credentials;
        let mut registrations = Vec::with_capacity(credentials.len());
        for credential in &mut credentials {
            let (models, auth_updated) =
                if let Some(models) = state.plugin_executor_models.get(&credential.id) {
                    (Arc::clone(models), false)
                } else {
                    let (models, handled, auth_updated) = resolved_models
                        .remove(&credential.id)
                        .expect("credential models were resolved before plugin selection");
                    let models = if handled {
                        models
                    } else {
                        let mut combined = models.to_vec();
                        if let Some(additions) =
                            state.plugin_static_models.get(credential.provider.as_ref())
                        {
                            combined.extend(
                                publish_credential_models(
                                    additions.to_vec(),
                                    &config.value,
                                    credential,
                                    false,
                                )
                                .iter()
                                .cloned(),
                            );
                        }
                        let mut unique = BTreeMap::new();
                        for model in combined {
                            unique.entry(model.id.clone()).or_insert(model);
                        }
                        unique.into_values().collect::<Vec<_>>().into()
                    };
                    (models, auth_updated)
                };
            credential.models = models.iter().map(|model| model.id.clone()).collect();
            if let Some(previous) = self.scheduler.credential(&credential.id) {
                if !auth_updated {
                    credential.created_at = previous.created_at.or(credential.created_at);
                    if previous.attributes.get("source_sha256")
                        == credential.attributes.get("source_sha256")
                    {
                        credential.updated_at = previous.updated_at;
                    }
                }
                credentials::preserve_refresh_lifecycle(&previous, credential);
                credential.registration_epoch = previous.registration_epoch;
                credential.generation = credential.generation.max(previous.generation);
                credential.credential_version = previous.credential_version;
                if !same_credential(credential, &previous) {
                    credential.generation =
                        previous.generation.checked_add(1).ok_or_else(|| {
                            RuntimeError::Invalid("credential generation overflow".into())
                        })?;
                }
                if !credentials::same_grant(credential, &previous) {
                    credential.credential_version =
                        previous.credential_version.checked_add(1).ok_or_else(|| {
                            RuntimeError::Invalid("credential version overflow".into())
                        })?;
                }
            } else {
                credential.generation = credential.generation.max(1);
                credential.credential_version = credential.credential_version.max(1);
            }
            if credential.created_at.is_none() || credential.updated_at.is_none() {
                let time = credential
                    .attributes
                    .get("path")
                    .and_then(|path| {
                        std::fs::metadata(path)
                            .and_then(|info| info.modified())
                            .ok()
                    })
                    .map(chrono::DateTime::<chrono::Utc>::from)
                    .unwrap_or_else(chrono::Utc::now);
                credential.created_at.get_or_insert(time);
                credential.updated_at.get_or_insert(time);
            }
            registrations.push((credential.id.clone(), models));
        }
        let validator = Scheduler::default();
        validator
            .replace(credentials.iter().cloned().map(Arc::new).collect())
            .map_err(invalid)?;
        let mut executor_ids: BTreeSet<ProviderId> = native.keys().cloned().collect();
        for plugin in &state.loaded {
            executor_ids.extend(plugin.executor_providers().map(Arc::from));
        }

        let _host_auth_publication = self.host_auth_save.lock().await;
        if self.host_auth_revision.load(Ordering::Acquire) != host_auth_revision {
            return Err(RuntimeError::Invalid(
                "host auth changed during credential publication".into(),
            ));
        }
        let pool_generation = self.transport.advance_pool_generation();
        for credential in &mut credentials {
            credential.pool_generation = pool_generation;
        }
        if let Some(ProviderExecutor::Codex(codex)) = native.get("codex").map(Arc::as_ref) {
            for id in state
                .credentials
                .keys()
                .filter(|id| !credentials.iter().any(|credential| credential.id == **id))
            {
                codex.close_auth_execution_sessions(id);
            }
        }
        // Remove stale explicit plugin bindings too, not merely global executor identities.
        for provider in &state.executors {
            self.coordinator.remove_executor(provider);
        }
        // Explicit bindings survive arbitration; only selected owners become defaults.
        for (index, plugin) in state.loaded.iter().enumerate() {
            let models: Models = plugin
                .models
                .values()
                .flat_map(|models| models.iter().cloned())
                .collect::<Vec<_>>()
                .into();
            for provider in plugin.executor_providers() {
                self.coordinator.bind_plugin_executor(
                    Arc::from(provider),
                    plugin.adapter.clone(),
                    plugin._bridge.clone(),
                    self.catalogs.clone(),
                    models.clone(),
                    bindings.get(provider) == Some(&index),
                );
            }
        }
        // A native provider retains inference priority; its explicit plugin binding stays available.
        for (provider, executor) in native {
            self.coordinator.register_executor(provider, executor);
        }
        self.scheduler.configure(scheduler_config(&config.value));
        self.scheduler
            .replace(credentials.into_iter().map(Arc::new).collect())
            .map_err(invalid)?;
        let active: BTreeMap<_, _> = self
            .scheduler
            .credentials()
            .into_iter()
            .map(|credential| (credential.id.clone(), credential))
            .collect();
        for id in state
            .credentials
            .keys()
            .filter(|id| !active.contains_key(*id))
        {
            self.registry.unregister(id);
        }
        for (id, models) in registrations {
            if let Some(credential) = active.get(&id) {
                if credential.disabled
                    || credential.status.as_ref() == "disabled"
                    || models.is_empty()
                {
                    self.registry.unregister(&id);
                    state.epochs.remove(&id);
                } else {
                    let epoch = self.registry.register(
                        id.clone(),
                        credential.provider.clone(),
                        Arc::from([]),
                    );
                    if !self.registry.replace_fenced(&id, epoch, models) {
                        return Err(RuntimeError::Invalid(
                            "model publication was superseded".into(),
                        ));
                    }
                    state.epochs.insert(id, epoch);
                }
            }
        }
        self.scheduler.project_registry();
        state.credentials = active;
        state.executors = executor_ids;
        let mut catalog_changed = false;
        for key in ["catalog", "codex-catalog", "devin-catalog"] {
            let source = config.value["models"][key]
                .as_str()
                .unwrap_or_default()
                .trim();
            if state
                .catalog_sources
                .get(key)
                .is_none_or(|(previous, _)| previous != source)
            {
                if let Some((_, stop)) = state.catalog_sources.remove(key) {
                    catalog_changed = true;
                    stop.cancel();
                }
                state
                    .catalog_sources
                    .insert(key, (source.to_owned(), CancellationToken::new()));
            }
        }
        state.source_config = Some(config.clone());
        state.source_credentials = source_credentials;
        state.source_credential_files = source_credential_files;
        state.home = home;
        state.revision += 1;
        let plugins: Arc<[Arc<PluginAdapter>]> = state
            .loaded
            .iter()
            .map(|plugin| plugin.adapter.clone())
            .collect();
        self.coordinator.set_plugins(plugins.clone());
        self.coordinator.clear_management_auth_plugins();
        for plugin in state.loaded.iter().rev() {
            for provider in &plugin.auth_providers {
                self.coordinator
                    .register_plugin_auth_provider(provider.clone(), plugin.adapter.clone())
                    .map_err(invalid)?;
            }
        }
        *self.plugins.write().unwrap_or_else(|e| e.into_inner()) = plugins;
        *self
            .management_plugin_snapshot
            .write()
            .unwrap_or_else(|e| e.into_inner()) = state.loaded.clone();
        for plugin in &state.loaded {
            plugin
                .services
                .config
                .publish(Arc::new(config.value.clone()));
        }
        self.coordinator.set_config(config.clone());
        let directory = self.options.log_directory.clone().unwrap_or_else(|| {
            resolve_log_directory(
                self.options.writable_path.as_deref(),
                self.authority
                    .as_ref()
                    .map(|authority| authority.auth_dir())
                    .unwrap_or_else(|| PathBuf::from("."))
                    .as_path(),
            )
        });
        self.app_logger.configure(
            directory.clone(),
            self.home.is_none() && boolean(&config.value, "logging-to-file"),
            unsigned(&config.value, "logs-max-total-size-mb"),
        )?;
        self.logger
            .configure(logging_config(&config.value, directory));
        self.tunnel.update_config(&config);
        self.publish_relay_config(config);
        self.config_changed.notify_one();
        if catalog_changed {
            self.catalog_changed.notify_one();
        }
        Ok(())
    }

    fn publish_kv(&self, config: &Config, home: bool) -> Result<bool> {
        let ttl = config.value["kv-store"]["thought-signature-ttl"]
            .as_str()
            .and_then(|value| super::cli::parse_duration(value.trim()))
            .filter(|nanos| *nanos > 0)
            .map(|nanos| Duration::from_nanos(nanos as u64))
            .unwrap_or(crate::translate::common::signature::SIGNATURE_TTL);
        self.signatures.set_ttl(ttl);
        if !home
            && config.value["kv-store"]["disabled"].as_bool() != Some(true)
            && let Some(authority) = &self.authority
        {
            let path = resolve_configured_path(
                config.value["kv-store"]["path"].as_str().unwrap_or(""),
                &authority.auth_dir(),
            );
            match path {
                Ok(path) => {
                    if let Err(error) = self.kv_lifecycle.publish(Some(&path)) {
                        tracing::warn!(%error, "configured KV store unavailable");
                    }
                }
                Err(error) => {
                    self.kv_lifecycle.publish_unavailable(&error);
                    tracing::warn!(%error, "configured KV path unavailable");
                }
            }
            return Ok(true);
        }
        self.kv_lifecycle.publish(None)?;
        Ok(false)
    }

    fn native_executors(
        &self,
        config: &Value,
        home: Option<Arc<HomeClient>>,
        persistent_kv: bool,
    ) -> Result<BTreeMap<ProviderId, Arc<ProviderExecutor>>> {
        let config = Arc::new(config.clone());
        let state = match &home {
            Some(home) => providers::claude::ClaudeState::Home(home.clone()),
            None => providers::claude::ClaudeState::Managed(self.kv_lifecycle.handle()),
        };
        let claude = || {
            providers::claude::ClaudeProvider::new(
                self.transport.clone(),
                self.credentials.clone(),
                config.clone(),
                self.catalogs.clone(),
                state.clone(),
            )
            .with_signature_cache(self.signatures.clone())
        };
        let gemini = || {
            providers::gemini::GeminiProvider::new(
                self.transport.clone(),
                config.clone(),
                self.catalogs.clone(),
                home.clone(),
            )
        };
        let mut antigravity = providers::antigravity::AntigravityProvider::new_with_signature_cache(
            self.transport.clone(),
            self.credentials.clone(),
            config.clone(),
            self.catalogs.clone(),
            home.clone(),
            self.signatures.clone(),
        );
        if persistent_kv {
            antigravity = antigravity.with_managed_kv(self.kv_lifecycle.handle());
        }
        let mut out = BTreeMap::new();
        out.insert(
            Arc::from("claude"),
            Arc::new(ProviderExecutor::Claude(claude())),
        );
        out.insert(
            Arc::from("codex"),
            Arc::new(ProviderExecutor::Codex(
                providers::codex::CodexProvider::new_with_session_store(
                    self.transport.clone(),
                    self.credentials.clone(),
                    self.authority
                        .as_ref()
                        .map(|authority| authority.refresh_journal())
                        .transpose()?
                        .map(Arc::new),
                    config.clone(),
                    self.catalogs.clone(),
                    home.clone(),
                    self.codex_sessions.clone(),
                ),
            )),
        );
        for id in ["gemini", "gemini-interactions", "vertex"] {
            out.insert(Arc::from(id), Arc::new(ProviderExecutor::Gemini(gemini())));
        }
        out.insert(
            Arc::from("aistudio"),
            Arc::new(ProviderExecutor::Gemini(
                providers::gemini::GeminiProvider::aistudio(
                    self.transport.clone(),
                    config.clone(),
                    self.catalogs.clone(),
                    self.relay.clone(),
                    home.clone(),
                ),
            )),
        );
        out.insert(
            Arc::from("antigravity"),
            Arc::new(ProviderExecutor::Antigravity(antigravity)),
        );
        let kimi = Arc::new(ProviderExecutor::Kimi(providers::kimi::KimiProvider::new(
            self.transport.clone(),
            self.credentials.clone(),
            config.clone(),
            self.catalogs.clone(),
            home.clone(),
            Arc::new(claude()),
            state,
        )));
        for id in ["kimi", "kimi-ai", "kimi.ai", "kimi.com"] {
            out.insert(Arc::from(id), kimi.clone());
        }
        let xai = Arc::new(providers::xai::XaiProvider::new(
            self.transport.clone(),
            config.clone(),
            self.catalogs.clone(),
            home.clone(),
        ));
        let mut previous_xai = self.xai.lock().unwrap_or_else(|e| e.into_inner());
        xai.start_version_updater(
            previous_xai.upgrade().as_deref(),
            self.tasks.cancel.clone(),
            Arc::from(
                config
                    .get("proxy-url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim(),
            ),
        );
        *previous_xai = Arc::downgrade(&xai);
        out.insert(Arc::from("xai"), Arc::new(ProviderExecutor::Xai(xai)));
        out.insert(
            Arc::from("copilot"),
            Arc::new(ProviderExecutor::Copilot(
                providers::copilot::CopilotProvider::new_with_continuation_state(
                    self.transport.clone(),
                    self.credentials.clone(),
                    config.clone(),
                    self.catalogs.clone(),
                    home.clone(),
                    self.copilot_continuation.clone(),
                ),
            )),
        );
        out.insert(
            Arc::from("devin"),
            Arc::new(ProviderExecutor::Devin(
                providers::devin::DevinProvider::new(
                    self.transport.clone(),
                    config.clone(),
                    self.catalogs.clone(),
                ),
            )),
        );
        out.insert(
            Arc::from("meta"),
            Arc::new(ProviderExecutor::Meta(providers::meta::MetaProvider::new(
                self.transport.clone(),
                self.credentials.clone(),
                config.clone(),
                self.catalogs.clone(),
                home.clone(),
            ))),
        );
        let mut compatible = BTreeSet::from([Arc::from("openai-compatibility")]);
        for credential in credentials::synthesize_config(&config)? {
            if credential.provider.starts_with("openai-compatible-") {
                compatible.insert(credential.provider);
            }
        }
        if let Some(files) = &self.credentials {
            for credential in files.snapshot().iter() {
                if credential.provider.starts_with("openai-compatible-") {
                    compatible.insert(credential.provider.clone());
                }
            }
        }
        for id in compatible {
            out.insert(
                id.clone(),
                Arc::new(ProviderExecutor::OpenAi(
                    providers::openai::OpenAiCompatProvider::new(
                        id,
                        self.transport.clone(),
                        self.credentials.clone(),
                        config.clone(),
                        self.catalogs.clone(),
                        home.clone(),
                    ),
                )),
            );
        }
        Ok(out)
    }

    fn spawn(&self, task: impl Future<Output = Result<()>> + Send + 'static) {
        self.workers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .spawn(task);
    }
    fn start_workers(self: &Arc<Self>) {
        if let Some(authority) = self
            .authority
            .as_ref()
            .filter(|authority| !matches!(authority.as_ref(), Authority::Local(_)))
        {
            let authority = authority.clone();
            let changed = self.persistence_changed.clone();
            let stop = self.stop.clone();
            self.spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => return Ok(()),
                        _ = changed.notified() => {},
                    }
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => return Ok(()),
                        result = tokio::time::timeout(Duration::from_secs(30), authority.persist_watched_files()) => {
                            match result {
                                Ok(Ok(())) => {},
                                Ok(Err(error)) => tracing::warn!(%error, "filesystem changes could not be persisted"),
                                Err(error) => tracing::warn!(%error, "filesystem persistence timed out"),
                            }
                        }
                    }
                }
            });
        }
        if let Some(credentials) = &self.credentials {
            let credentials = credentials.clone();
            let stop = self.stop.clone();
            let interval = self.options.watch_interval;
            self.spawn(async move { credentials.watch(interval, stop).await });
        }
        if self.authority.is_some() {
            let weak = Arc::downgrade(self);
            let stop = self.stop.clone();
            let interval = self.options.watch_interval;
            self.spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = stop.cancelled() => return Ok(()),
                        _ = ticker.tick() => {
                            let Some(app) = weak.upgrade() else { return Ok(()); };
                            if let Err(error) = app.reload().await { tracing::warn!(%error, "configuration reload rejected"); }
                            if boolean(&app.config.read().unwrap_or_else(|e| e.into_inner()).value, "save-cooldown-status") {
                                let records = app.scheduler.cooldown_state(Instant::now(), chrono::Utc::now());
                                if let Some(authority) = &app.authority {
                                    if let Err(error) = authority.save_cooldown_state(&records).await {
                                        tracing::warn!(%error, "failed to persist cooldown state");
                                    }
                                }
                            }
                            app.coordinator.revalidate_devin_quotas(Instant::now(), chrono::Utc::now(), stop.child_token()).await;
                        }
                    }
                }
            });
        }
        if let Some(home) = &self.home {
            let home = home.clone();
            let weak = Arc::downgrade(self);
            let drain_tasks = self.tasks.clone();
            let stop = self.stop.clone();
            let drain_stop = stop.clone();
            let failure_stop = stop.clone();
            self.spawn(async move {
                let result = home.run(
                    stop,
                    move |applying, bytes| {
                        let weak = weak.clone();
                        async move {
                            let app = weak.upgrade().ok_or(crate::home::HomeError::Cancelled)?;
                            let _reload = app.reload_gate.lock().await;
                            let config =
                                home_overlay(&app.node_config, &bytes).map_err(|error| {
                                    crate::home::HomeError::Protocol(error.to_string())
                                })?;
                            let config=Arc::new(config);
                            loop {
                                match app.apply_home(applying.clone(), config.clone()).await {
                                    Ok(()) => break Ok(()),
                                    Err(error) => tracing::warn!(%error,"Home plugin/config staging failed; retrying"),
                                }
                                tokio::select! {
                                    _ = app.stop.cancelled() => break Err(crate::home::HomeError::Cancelled),
                                    _ = tokio::time::sleep(Duration::from_secs(1)) => {},
                                }
                            }
                        }
                    },
                    move |client, mode| {
                        let tasks = drain_tasks.clone();
                        let stop = drain_stop.clone();
                        async move {
                            if mode == DrainMode::Pending {
                                client.wait_pending().await;
                                return Ok(());
                            }
                            if stop.is_cancelled() {
                                tasks.shutdown().await.map_err(|error| {
                                    crate::home::HomeError::Protocol(error.to_string())
                                })
                            } else {
                                client.cancel_executions().await;
                                Ok(())
                            }
                        }
                    },
                )
                .await;
                if result.is_err() {
                    failure_stop.cancel();
                }
                result.map_err(invalid)
            });
            let mut current = self.home.as_ref().unwrap().subscribe();
            let weak = Arc::downgrade(self);
            let stop = self.stop.clone();
            self.spawn(async move {
                loop {
                    tokio::select! {
                        _ = stop.cancelled() => return Ok(()),
                        changed = current.changed() => {
                            if changed.is_err() { return Ok(()); }
                            let Some(app) = weak.upgrade() else { return Ok(()); };
                            let client = current.borrow_and_update().clone();
                            if let Some(client) = client {
                                app.coordinator.set_home(client.clone(), app.home.as_ref().unwrap().releases.clone());
                                app.logger.set_home(Some(client.clone()));
                                app.app_logger.home.bind(client);
                            } else if !app.closing.load(Ordering::Acquire) {
                                app.coordinator.clear_home();
                            }
                        }
                    }
                }
            });
        }
        if self.home.is_none() {
            let cleaner = self
                .logger
                .start_cleaner(self.app_logger.clone(), self.stop.clone());
            self.spawn(async move {
                cleaner.await?;
                Ok(())
            });
        }
    }

    /// Stop admission sources before calling; finish settlement/releases before authorities close.
    pub async fn shutdown(&self) -> Result<()> {
        let mut done = self.shutdown.lock().await;
        if let Some(result) = done.as_ref() {
            return result.clone().map_err(RuntimeError::Invalid);
        }
        self.closing.store(true, Ordering::Release);
        if let Some(home) = self.current_home() {
            home.fence_dispatch();
        }
        self.relay.stop();
        self.tunnel.close();
        // Stop staging waiters without cancelling admitted executions or their final usage.
        self.plugin_apply_stop.cancel();
        let mut failure = None;
        // Cancel callback waits while permitting final usage publication during execution drain.
        let quiescing: Vec<_> = {
            let publication = self.publication.lock().await;
            publication
                .loaded
                .iter()
                .chain(&publication.retired)
                .map(|plugin| {
                    (
                        plugin.adapter.clone(),
                        plugin.services.clone(),
                        plugin.needs_recovery,
                    )
                })
                .collect()
        };
        for (adapter, services, needs_recovery) in &quiescing {
            if *needs_recovery {
                if let Some(publisher) = self.coordinator.usage_publisher() {
                    publisher.clear_usage_replacement(adapter.native.id());
                }
            }
            if adapter.native.is_closed() {
                continue;
            }
            services.close_instance(&adapter.native);
            adapter.native.cancel_callbacks();
        }
        self.stop.cancel();
        let mut workers =
            std::mem::take(&mut *self.workers.lock().unwrap_or_else(|e| e.into_inner()));
        // Cancel execution ownership first; Home's final drain can now flush its final release.
        self.tasks.cancel.cancel();
        while let Some(result) = workers.join_next().await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    failure.get_or_insert(error);
                }
                Err(error) => {
                    failure.get_or_insert(error.into());
                }
            }
        }
        if let Err(error) = self.tasks.shutdown().await {
            failure.get_or_insert(error);
        }
        if let Some(publisher) = self.coordinator.usage_publisher() {
            publisher.clear_usage_replacements();
        }
        self.coordinator.clear_home();
        self.app_logger.home.stop().await;
        let mut publication = self.publication.lock().await;
        let mut loaded = std::mem::take(&mut publication.loaded);
        publication.retired.append(&mut loaded);
        for plugin in &publication.retired {
            if plugin.adapter.native.is_closed() {
                continue;
            }
            plugin.adapter.native.shutdown();
        }
        publication.retired.clear();
        self.coordinator.set_plugins(Arc::from([]));
        *self.plugins.write().unwrap_or_else(|e| e.into_inner()) = Arc::from([]);
        self.management_plugin_snapshot
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        if let Some(authority) = &self.authority {
            if boolean(
                &self.config.read().unwrap_or_else(|e| e.into_inner()).value,
                "save-cooldown-status",
            ) {
                let records = self
                    .scheduler
                    .cooldown_state(Instant::now(), chrono::Utc::now());
                if let Err(error) = authority.save_cooldown_state(&records).await {
                    failure.get_or_insert(error);
                }
            }
        }
        if let Some(kv) = self.kv_lifecycle.current() {
            kv.close();
        }
        *done = Some(
            failure
                .as_ref()
                .map_or(Ok(()), |error| Err(error.to_string())),
        );
        failure.map_or(Ok(()), Err)
    }
}

fn credential_file_fingerprints(directory: &Path) -> Result<BTreeMap<PathBuf, Option<[u8; 32]>>> {
    use sha2::Digest;

    let mut fingerprints = BTreeMap::new();
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if !path
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
        {
            continue;
        }
        let fingerprint = std::fs::read(&path)
            .ok()
            .map(|bytes| sha2::Sha256::digest(bytes).into());
        fingerprints.insert(path, fingerprint);
    }
    Ok(fingerprints)
}

fn same_credential(a: &CredentialSnapshot, b: &CredentialSnapshot) -> bool {
    a.id == b.id
        && a.provider == b.provider
        && a.auth_index == b.auth_index
        && a.prefix == b.prefix
        && a.label == b.label
        && a.file_name == b.file_name
        && a.status == b.status
        && a.disabled == b.disabled
        && a.unavailable == b.unavailable
        && a.proxy_url == b.proxy_url
        && a.attributes == b.attributes
        && a.metadata == b.metadata
        && a.models == b.models
        && a.priority == b.priority
        && a.weight == b.weight
        && a.capacity == b.capacity
}
fn invalid(error: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Invalid(error.to_string())
}
fn unsigned(config: &Value, key: &str) -> u64 {
    config[key].as_u64().unwrap_or(0)
}
fn boolean(config: &Value, key: &str) -> bool {
    config[key].as_bool().unwrap_or(false)
}
fn resolve_auth_dir(path: &str) -> Result<PathBuf> {
    if path == "~" || path.starts_with("~/") {
        let home = std::env::var_os("HOME")
            .ok_or_else(|| RuntimeError::Invalid("home directory is unavailable".into()))?;
        Ok(PathBuf::from(home).join(path.strip_prefix("~/").unwrap_or("")))
    } else {
        Ok(PathBuf::from(path))
    }
}
fn home_overlay(node: &Config, bytes: &[u8]) -> Result<Config> {
    let mut config = Config::parse_yaml(bytes).map_err(invalid)?;
    let store_auth = config
        .value
        .pointer("/plugins/store-auth")
        .cloned()
        .unwrap_or(Value::Null);
    for key in ["host", "port", "tls", "server-id", "home"] {
        if let Some(value) = node.value.get(key) {
            config.value[key] = value.clone();
        }
    }
    config.value["home"]["enabled"] = Value::Bool(true);
    crate::home::force_home_runtime_config(&mut config.value);
    config.value["plugins"]["store-auth"] = store_auth;
    Ok(config)
}
fn logging_config(config: &Value, directory: PathBuf) -> LoggingConfig {
    LoggingConfig {
        request_log: boolean(config, "request-log"),
        commercial_mode: boolean(config, "commercial-mode"),
        error_logs_max_files: unsigned(config, "error-logs-max-files") as usize,
        logs_max_total_size_mb: unsigned(config, "logs-max-total-size-mb"),
        directory,
        version: env!("CARGO_PKG_VERSION").into(),
    }
}
fn scheduler_config(config: &Value) -> SchedulerConfig {
    let routing = &config["routing"];
    let affinity_enabled = routing["session-affinity"].as_bool().unwrap_or(false);
    SchedulerConfig {
        devin_model_level_cooling: config
            .pointer("/devin/model-level-cooling")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        strategy: match routing["strategy"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "fill-first" | "fillfirst" | "ff" => Strategy::FillFirst,
            "weighted-round-robin" | "weightedroundrobin" | "wrr" => Strategy::WeightedRoundRobin,
            _ => Strategy::RoundRobin,
        },
        affinity: AffinityConfig {
            enabled: affinity_enabled,
            ttl: routing["session-affinity-ttl"]
                .as_str()
                .and_then(|value| super::cli::parse_duration(value.trim()))
                .and_then(|value| u64::try_from(value).ok())
                .filter(|value| *value > 0)
                .map(|value| Duration::from_nanos(value).max(Duration::from_secs(1)))
                .unwrap_or(Duration::from_secs(3600)),
            rebind: match routing["session-affinity-rebind-on"]
                .as_str()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
                .as_str()
            {
                "never" => RebindPolicy::Never,
                "quota" => RebindPolicy::Quota,
                _ => RebindPolicy::Any,
            },
            subagent_affinity: !affinity_enabled
                || routing["session-affinity-subagents"]
                    .as_bool()
                    .unwrap_or(true),
            never_models: routing["session-affinity-rebind-on-models"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(crate::scheduler::canonical_model)
                .filter(|model| !model.is_empty())
                .map(|model| Arc::from(model.to_ascii_lowercase()))
                .collect(),
            ..Default::default()
        },
        retry: RetryConfig {
            request_retry: unsigned(config, "request-retry") as u32,
            max_retry_credentials: unsigned(config, "max-retry-credentials") as usize,
            max_retry_interval: Duration::from_secs(unsigned(config, "max-retry-interval")),
        },
        disable_cooling: boolean(config, "disable-cooling"),
        transient_error_cooldown: match config
            .get("transient-error-cooldown-seconds")
            .and_then(Value::as_i64)
            .unwrap_or(0)
        {
            seconds if seconds < 0 => None,
            seconds => Some(Duration::from_secs(seconds as u64)),
        },
    }
}

#[cfg(test)]
#[test]
fn routing_affinity_uses_public_config_keys_and_duration_units() {
    for (ttl, seconds) in [("2h30m", 9000), ("500ms", 1)] {
        let bytes = format!(
            "routing:\n  strategy: weightedroundrobin\n  session-affinity: true\n  session-affinity-ttl: {ttl}\n  session-affinity-rebind-on: quota\n  session-affinity-subagents: false\n  session-affinity-rebind-on-models: [\"Claude(high)\"]\n"
        );
        let config = Config::parse_yaml(bytes.as_bytes()).unwrap();
        let scheduler = scheduler_config(&config.value);
        assert_eq!(scheduler.strategy, Strategy::WeightedRoundRobin);
        assert!(scheduler.affinity.enabled);
        assert_eq!(scheduler.affinity.ttl, Duration::from_secs(seconds));
        assert_eq!(scheduler.affinity.rebind, RebindPolicy::Quota);
        assert_eq!(scheduler.affinity.subagent_affinity, false);
        assert_eq!(scheduler.affinity.policy_for("CLAUDE"), RebindPolicy::Never);
        assert_eq!(scheduler.affinity.policy_for("codex"), RebindPolicy::Quota);
    }
}

fn credential_models(
    catalogs: &Catalogs,
    config: &Value,
    credential: &CredentialSnapshot,
) -> Models {
    let codex_api_key = credential.provider.as_ref() == "codex"
        && crate::scheduler::auth_kind(credential)
            == Some(crate::scheduler::CandidateAuthKind::ApiKey);
    let channel = match credential.provider.as_ref() {
        "codex" if codex_api_key => "codex-pro",
        "codex" => match credential
            .attributes
            .get("plan_type")
            .map(String::as_str)
            .unwrap_or("")
            .trim()
        {
            plan if plan.eq_ignore_ascii_case("plus") => "codex-plus",
            plan if plan.eq_ignore_ascii_case("team")
                || plan.eq_ignore_ascii_case("business")
                || plan.eq_ignore_ascii_case("go") =>
            {
                "codex-team"
            }
            plan if plan.eq_ignore_ascii_case("free") => "codex-free",
            _ => "codex-pro",
        },
        "gemini-interactions" => "gemini",
        "kimi-ai" | "kimi.ai" | "kimi.com" => "kimi",
        provider => provider,
    };
    let mut models = Vec::new();
    if let Some(configured) = credential
        .metadata
        .get("models")
        .and_then(Value::as_array)
        .filter(|_| !crate::core::request_scoped::oauth(credential))
        .filter(|models| !models.is_empty())
    {
        let compatible = credential.provider.as_ref() == "openai-compatibility"
            || credential.provider.starts_with("openai-compatible-");
        let (owner, kind) = match credential.provider.as_ref() {
            _ if compatible => (
                credential
                    .attributes
                    .get("compat_name")
                    .map_or("", String::as_str),
                "openai-compatibility",
            ),
            "gemini" | "gemini-interactions" => ("google", "gemini"),
            "vertex" => ("google", "vertex"),
            "claude" => ("anthropic", "claude"),
            "codex" => ("openai", "openai"),
            provider => (provider, provider),
        };
        let template = ModelInfo {
            object: Arc::from("model"),
            kind: Arc::from(kind),
            owned_by: Arc::from(owner),
            created: chrono::Utc::now().timestamp(),
            user_defined: !compatible,
            ..Default::default()
        };
        let mut seen = BTreeSet::new();
        for entry in configured {
            let name = entry
                .as_str()
                .or_else(|| entry["name"].as_str())
                .unwrap_or("")
                .trim();
            let id = entry["alias"]
                .as_str()
                .filter(|alias| !alias.trim().is_empty())
                .unwrap_or(name)
                .trim();
            if id.is_empty() || (!compatible && !seen.insert(id.to_lowercase())) {
                continue;
            }
            let mut model = template.clone();
            model.id = Arc::from(id);
            if !compatible {
                let base = crate::translate::common::thinking::parse_suffix(name)
                    .model
                    .trim();
                if let Some(info) = catalogs.lookup_in(name, channel) {
                    model.native_capabilities = info.native_capabilities.clone();
                    if base == name {
                        model.thinking = info.thinking.clone();
                    }
                }
                if model.thinking.is_none() {
                    model.thinking = catalogs.lookup(base).and_then(|info| info.thinking.clone());
                }
            }
            let display_name = entry
                .get("display-name")
                .or_else(|| entry.get("display_name"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .unwrap_or(if compatible || name.is_empty() {
                    id
                } else {
                    name
                });
            model
                .metadata
                .insert("display_name".into(), json!(display_name));
            if let Some(context_length) = entry
                .get("max-context-length")
                .or_else(|| entry.get("max_context_length"))
                .and_then(Value::as_i64)
                .filter(|value| *value > 0)
            {
                model
                    .metadata
                    .insert("context_length".into(), json!(context_length));
                model
                    .metadata
                    .insert("max_context_length".into(), json!(context_length));
            }
            model.support_configuration_update = entry
                .get("support-configuration-update")
                .or_else(|| entry.get("support_configuration_update"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if compatible {
                if entry["image"].as_bool() == Some(true) {
                    model.kind = Arc::from("openai-image");
                }
                for (source, target) in [
                    ("input-modalities", "supported_input_modalities"),
                    ("input_modalities", "supported_input_modalities"),
                    ("output-modalities", "supported_output_modalities"),
                    ("output_modalities", "supported_output_modalities"),
                ] {
                    if let Some(modalities) = entry
                        .get(source)
                        .and_then(Value::as_array)
                        .filter(|modalities| !modalities.is_empty())
                    {
                        if target == "supported_input_modalities" {
                            model
                                .metadata
                                .insert("explicit_input_modalities".into(), json!(true));
                        }
                        let mut seen = BTreeSet::new();
                        let modalities: Vec<_> = modalities
                            .iter()
                            .filter_map(Value::as_str)
                            .map(str::trim)
                            .filter(|value| !value.is_empty())
                            .map(str::to_ascii_lowercase)
                            .filter(|value| seen.insert(value.clone()))
                            .collect();
                        if !modalities.is_empty() {
                            model.metadata.insert(target.into(), json!(modalities));
                        }
                    }
                }
            }
            if let Some(mut thinking) = entry.get("thinking").and_then(credential_thinking) {
                if thinking.disable_type.is_empty()
                    && let Some(previous) = model.thinking.take()
                {
                    thinking.disable_type = previous.disable_type;
                }
                model.thinking = Some(thinking);
            }
            let mut default_levels = compatible && entry["image"].as_bool() != Some(true);
            if kind == "vertex" {
                let normalized = crate::providers::gemini::vertex::normalize_model(name);
                let partner = normalized.split_once('/').filter(|(publisher, model)| {
                    !publisher.is_empty()
                        && !publisher.eq_ignore_ascii_case("google")
                        && !model.is_empty()
                });
                if let Some((publisher, _)) = partner {
                    model.owned_by = Arc::from(publisher);
                }
                default_levels = entry["openapi"]
                    .as_bool()
                    .or_else(|| credential.attributes.get("openapi")?.parse().ok())
                    .unwrap_or_else(|| partner.is_some_and(|(_, id)| !id.contains('/')));
            }
            if default_levels && model.thinking.is_none() {
                model.thinking = Some(ThinkingSupport {
                    levels: vec!["low".into(), "medium".into(), "high".into()],
                    ..Default::default()
                });
            }
            if !name.is_empty() && name != id {
                model.metadata.insert("source_model_id".into(), json!(name));
            }
            model.metadata.insert(
                "metadata_model_id".into(),
                json!(if name.is_empty() { id } else { name }),
            );
            models.push(Arc::new(model));
        }
    } else {
        models.extend(catalogs.models(channel).iter().map(|model| {
            if codex_api_key && model.support_configuration_update {
                let mut model = (**model).clone();
                model.support_configuration_update = false;
                Arc::new(model)
            } else {
                model.clone()
            }
        }));
    }
    if credential.provider.as_ref() == "vertex" && crate::core::request_scoped::oauth(credential) {
        let mut names = Vec::new();
        if let Some(raw) = credential.attributes.get("openapi_models") {
            names.extend(raw.split(','));
        }
        for key in ["openapi_models", "openapi-models", "models"] {
            match credential.metadata.get(key) {
                Some(Value::String(raw)) => names.extend(raw.split(',')),
                Some(Value::Array(entries)) => names.extend(
                    entries
                        .iter()
                        .filter_map(|entry| entry.as_str().or_else(|| entry["name"].as_str())),
                ),
                _ => {}
            }
        }
        let aliases = oauth_catalog_aliases(config, credential, "vertex");
        names.extend(aliases.iter().filter_map(|entry| entry["name"].as_str()));
        let mut seen: BTreeSet<_> = models
            .iter()
            .map(|model| model.id.to_ascii_lowercase())
            .collect();
        for name in names {
            let name = name.trim();
            if name.is_empty() || !seen.insert(name.to_ascii_lowercase()) {
                continue;
            }
            let resource = name.strip_prefix("publishers/").unwrap_or(name);
            let publisher = resource
                .split_once('/')
                .map(|(publisher, _)| {
                    if publisher.eq_ignore_ascii_case("models") {
                        "google"
                    } else {
                        publisher
                    }
                })
                .unwrap_or("google");
            let thinking = catalogs
                .lookup_in(name, "vertex")
                .and_then(|model| model.thinking.clone())
                .unwrap_or_else(|| ThinkingSupport {
                    levels: vec!["low".into(), "medium".into(), "high".into()],
                    ..Default::default()
                });
            models.push(Arc::new(ModelInfo {
                id: Arc::from(name),
                object: Arc::from("model"),
                kind: Arc::from("vertex"),
                owned_by: Arc::from(publisher),
                created: chrono::Utc::now().timestamp(),
                user_defined: true,
                thinking: Some(thinking),
                metadata: BTreeMap::from([
                    ("display_name".into(), json!(name)),
                    ("metadata_model_id".into(), json!(name)),
                ]),
                ..Default::default()
            }));
        }
    }
    publish_credential_models(models, config, credential, true)
}

fn publish_credential_models(
    mut models: Vec<Arc<ModelInfo>>,
    config: &Value,
    credential: &CredentialSnapshot,
    apply_aliases: bool,
) -> Models {
    let oauth = crate::core::request_scoped::oauth(credential);
    let exclusions: Vec<_> = if let Some(excluded) = credential.attributes.get("excluded_models") {
        excluded
            .split(',')
            .map(|rule| rule.trim().to_lowercase())
            .collect()
    } else if oauth {
        config["oauth-excluded-models"][credential.provider.as_ref()]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(|rule| rule.trim().to_lowercase())
            .collect()
    } else {
        Vec::new()
    };
    models.retain(|model| {
        !exclusions
            .iter()
            .any(|pattern| excluded_model(pattern, &model.id.to_lowercase()))
    });
    if apply_aliases
        && crate::scheduler::auth_kind(credential)
            != Some(crate::scheduler::CandidateAuthKind::ApiKey)
        && !credential.provider.eq_ignore_ascii_case("gemini")
    {
        let aliases = oauth_catalog_aliases(config, credential, &credential.provider);
        if !aliases.is_empty() {
            let mut aliased = Vec::new();
            let mut seen = BTreeSet::new();
            for model in models {
                let entries: Vec<_> = aliases
                    .iter()
                    .filter(|entry| {
                        entry["name"]
                            .as_str()
                            .is_some_and(|name| name.eq_ignore_ascii_case(&model.id))
                            && entry["alias"]
                                .as_str()
                                .is_some_and(|alias| !alias.trim().is_empty())
                    })
                    .collect();
                if entries.is_empty() || entries.iter().any(|entry| entry["fork"] == true) {
                    if seen.insert(model.id.to_ascii_lowercase()) {
                        aliased.push(model.clone());
                    }
                }
                for entry in entries {
                    let id = entry["alias"].as_str().unwrap().trim();
                    if !seen.insert(id.to_ascii_lowercase()) {
                        continue;
                    }
                    let mut alias = (*model).clone();
                    alias.id = Arc::from(id);
                    alias
                        .metadata
                        .insert("oauth_alias_source".into(), json!(model.id));
                    alias
                        .metadata
                        .entry("source_model_id".into())
                        .or_insert_with(|| json!(model.id));
                    if let Some(display) = entry["display-name"]
                        .as_str()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                    {
                        alias.metadata.insert("display_name".into(), json!(display));
                    }
                    aliased.push(Arc::new(alias));
                }
            }
            models = aliased;
        }
    }
    prefix_models(models, credential, config)
}
fn credential_thinking(value: &Value) -> Option<ThinkingSupport> {
    let mut value = value.clone();
    let thinking = value.as_object_mut()?;
    for (source, target) in [
        ("zero-allowed", "zero_allowed"),
        ("dynamic-allowed", "dynamic_allowed"),
        ("disable-type", "disable_type"),
    ] {
        if !thinking.contains_key(target) {
            if let Some(value) = thinking.remove(source) {
                thinking.insert(target.into(), value);
            }
        }
    }
    let mut support: ThinkingSupport = serde_json::from_value(value).ok()?;
    let mut seen = BTreeSet::new();
    support.levels.retain_mut(|level| {
        *level = level.trim().to_lowercase();
        support.zero_allowed |= level == "none";
        support.dynamic_allowed |= level == "auto";
        !level.is_empty() && seen.insert(level.clone())
    });
    Some(support)
}
fn oauth_catalog_aliases(
    config: &Value,
    credential: &CredentialSnapshot,
    channel: &str,
) -> Vec<Value> {
    let per_auth: Vec<_> = ["model_aliases", "model-aliases", "models"]
        .into_iter()
        .filter_map(|key| credential.metadata.get(key).and_then(Value::as_array))
        .flatten()
        .filter(|entry| {
            let name = entry["name"].as_str().unwrap_or("").trim();
            let alias = entry["alias"].as_str().unwrap_or("").trim();
            !name.is_empty() && !alias.is_empty() && name != alias
        })
        .cloned()
        .collect();
    let plugin = if per_auth.is_empty() {
        credential
            .attributes
            .get("plugin_model_aliases")
            .or_else(|| credential.attributes.get("model_aliases"))
            .and_then(|raw| serde_json::from_str::<Vec<Value>>(raw).ok())
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let mut aliases = Vec::new();
    let mut seen = BTreeSet::new();
    for entries in [
        Some(per_auth.as_slice()),
        Some(plugin.as_slice()),
        config["oauth-model-alias"]
            .as_object()
            .and_then(|map| {
                map.iter()
                    .find(|(key, _)| key.eq_ignore_ascii_case(channel))
                    .and_then(|(_, value)| value.as_array())
            })
            .map(Vec::as_slice),
    ]
    .into_iter()
    .flatten()
    {
        for entry in entries {
            let name = entry["name"].as_str().unwrap_or("").trim();
            let alias = entry["alias"].as_str().unwrap_or("").trim();
            if name.is_empty()
                || alias.is_empty()
                || name == alias
                || !seen.insert(alias.to_ascii_lowercase())
            {
                continue;
            }
            let mut entry = entry.clone();
            entry["name"] = json!(name);
            entry["alias"] = json!(alias);
            aliases.push(entry);
        }
    }
    aliases
}

fn prefix_models(
    models: Vec<Arc<ModelInfo>>,
    credential: &CredentialSnapshot,
    config: &Value,
) -> Models {
    let prefix = credential.prefix.trim();
    let force = boolean(config, "force-model-prefix");
    let mut out = BTreeMap::new();
    for model in models {
        if prefix.is_empty() || !force || model.id.as_ref() == prefix {
            out.entry(model.id.clone()).or_insert_with(|| model.clone());
        }
        if !prefix.is_empty() {
            let mut prefixed = (*model).clone();
            prefixed.id = Arc::from(format!("{prefix}/{}", model.id));
            out.entry(prefixed.id.clone())
                .or_insert_with(|| Arc::new(prefixed));
        }
    }
    out.into_values().collect()
}

fn quiesce_unsupported(error: &crate::plugin::PluginError) -> bool {
    if let crate::plugin::PluginError::Rpc(error) = error {
        if matches!(
            error.code.trim().to_ascii_lowercase().as_str(),
            "unknown_method" | "method_not_found" | "unsupported_method"
        ) {
            return true;
        }
    }
    let message = error.to_string().trim().to_ascii_lowercase();
    [
        "unknown method",
        "method not found",
        "unsupported method",
        "method unsupported",
        "method is not supported",
        "method not supported",
    ]
    .iter()
    .any(|indication| message.contains(indication))
}

impl Application {
    async fn configure_plugins(
        &self,
        state: &mut Publication,
        config: &Value,
        home: Option<Arc<HomeClient>>,
    ) -> Result<()> {
        use sha2::Digest;
        state.loaded.retain(|plugin| !plugin.needs_recovery);
        let files = self.management_plugin_files(state, config)?;
        let usage = self.coordinator.usage_publisher();
        let selected: BTreeSet<_> = files.iter().map(|(id, _, _)| id.clone()).collect();
        let mut previous = state.loaded.clone();
        previous.extend(
            state
                .retired
                .iter()
                .filter(|plugin| plugin.needs_recovery)
                .cloned(),
        );
        for plugin in previous.iter().chain(&state.retired) {
            if !selected.contains(plugin.adapter.native.id()) {
                plugin.adapter.native.shutdown();
            }
        }
        state
            .loaded
            .retain(|plugin| !plugin.adapter.native.is_closed());
        self.publish_retained_plugins(state);
        if let Some(usage) = &usage {
            for plugin in previous.iter().chain(&state.retired) {
                if !selected.contains(plugin.adapter.native.id()) {
                    usage.clear_usage_replacement(plugin.adapter.native.id());
                }
            }
        }
        previous.retain(|plugin| !plugin.adapter.native.is_closed());
        state
            .retired
            .retain(|plugin| !plugin.adapter.native.is_closed());
        let mut loaded = Vec::new();
        let bootstrap = self
            .bootstrap_plugins
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        for (id, path, item) in files {
            if let Some(plugin) = state.pending_plugin_cleanup.get(&id) {
                plugin.wait_shutdown().await;
            }
            state.pending_plugin_cleanup.remove(&id);
            let priority = item["priority"].as_i64().unwrap_or(0);
            if let Some(index) = previous.iter().position(|plugin| {
                plugin.adapter.native.id() == id
                    && !plugin.adapter.native.is_closed()
                    && plugin.path == path
                    && match (&plugin.home, &home) {
                        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                        (None, None) => true,
                        _ => false,
                    }
            }) {
                let mut plugin = previous.remove(index);
                if plugin.needs_recovery || plugin.config != item {
                    if let Some(usage) = &usage {
                        if !usage
                            .begin_usage_replacement(&id, self.stop.child_token())
                            .await
                        {
                            if !plugin.needs_recovery {
                                usage.finish_usage_replacement(&id).await;
                            }
                            return Err(invalid("plugin usage replacement cancelled"));
                        }
                    }
                    let mut recovering = plugin.clone();
                    recovering.needs_recovery = true;
                    self.record_retained_plugin(state, &recovering);
                    match self.reconfigure_plugin(&plugin, item, config).await {
                        Ok(updated) => plugin = updated,
                        Err(error) => {
                            tracing::warn!(plugin=%id,%error,"plugin reconfigure recovery failed");
                            plugin.needs_recovery = true;
                            self.record_retained_plugin(state, &plugin);
                            previous.push(plugin);
                            continue;
                        }
                    }
                }
                plugin.register_management(self.stop.child_token()).await;
                self.record_retained_plugin(state, &plugin);
                if let Some(usage) = &usage {
                    usage.finish_usage_replacement(&id).await;
                }
                loaded.push(plugin);
                continue;
            }
            let library_digest: [u8; 32] = match std::fs::read(&path) {
                Ok(bytes) => sha2::Sha256::digest(bytes).into(),
                Err(error) => {
                    tracing::warn!(plugin=%id,%error,"plugin load failed");
                    if let Some(index) = previous.iter().position(|plugin| {
                        plugin.adapter.native.id() == id && !plugin.needs_recovery
                    }) {
                        let mut plugin = previous.remove(index);
                        plugin.register_management(self.stop.child_token()).await;
                        loaded.push(plugin);
                    }
                    continue;
                }
            };
            if let Some(index) = previous
                .iter()
                .position(|plugin| plugin.adapter.native.id() == id)
            {
                let mut replaced = previous.remove(index);
                if let Some(usage) = &usage {
                    if !usage
                        .begin_usage_replacement(&id, self.stop.child_token())
                        .await
                    {
                        if !replaced.needs_recovery {
                            usage.finish_usage_replacement(&id).await;
                        }
                        return Err(invalid("plugin usage replacement cancelled"));
                    }
                }
                let needs_recovery = replaced.needs_recovery;
                replaced.needs_recovery = true;
                self.record_retained_plugin(state, &replaced);
                match replaced
                    .adapter
                    .native
                    .rpc::<Value>(self.stop.child_token(), "plugin.quiesce", &json!({}))
                    .await
                {
                    Ok(_) => {}
                    Err(error) if quiesce_unsupported(&error) => {
                        replaced.needs_recovery = needs_recovery;
                        self.record_retained_plugin(state, &replaced);
                    }
                    Err(error) => {
                        tracing::warn!(plugin=%id,%error,"plugin replacement quiesce failed; restoring previous configuration");
                        match self
                            .rollback_plugin_replacement(&replaced, priority, config)
                            .await
                        {
                            Ok(mut restored) => {
                                restored.register_management(self.stop.child_token()).await;
                                self.record_retained_plugin(state, &restored);
                                if let Some(usage) = &usage {
                                    usage.finish_usage_replacement(&id).await;
                                }
                                loaded.push(restored);
                            }
                            Err(error) => {
                                tracing::warn!(plugin=%id,%error,"plugin replacement rollback failed");
                                previous.push(replaced);
                            }
                        }
                        continue;
                    }
                }
                previous.push(replaced);
            }
            let mut staging = PluginStaging(Vec::new());
            let initialized: Result<LoadedPlugin> = async {
                let config_service = match &self.authority {
                    Some(authority) => {
                        ConfigService::new(Arc::new(config.clone()), authority.clone())
                    }
                    None => ConfigService::home(Arc::new(config.clone())),
                };
                let kv = match (home.clone(), self.authority.is_some()) {
                    (Some(home), _) => KvService::Home(home),
                    (None, true) => KvService::Managed(self.kv_lifecycle.handle()),
                    (None, false) => {
                        return Err(RuntimeError::Invalid(
                            "plugin KV authority unavailable".into(),
                        ));
                    }
                };
                let services = HostServices::new(
                    self.credentials.clone(),
                    self.registry.clone(),
                    self.catalogs.clone(),
                    self.scheduler.clone(),
                    kv,
                    config_service,
                    self.coordinator.clone(),
                    self.transport.clone(),
                    tokio::runtime::Handle::current(),
                );
                let services = services;
                let adopted = bootstrap
                    .as_ref()
                    .and_then(|bootstrap| bootstrap.take(&id, &path, &library_digest, &services));
                let (bridge, adapter, accepted_item) = if let Some((adapter, bridge, item)) =
                    adopted
                {
                    staging.0.push(adapter.native.clone());
                    state
                        .pending_plugin_cleanup
                        .insert(id.clone(), adapter.native.clone());
                    (bridge, adapter, item)
                } else {
                    let (native, bridge) = services
                        .load_plugin_with_registry(
                            Arc::<str>::from(id.as_str()),
                            &path,
                            self.stream_registry.clone(),
                        )
                        .map_err(invalid)?;
                    // Publication retains physical cleanup ownership if this waiter is cancelled.
                    staging.0.push(native.clone());
                    state
                        .pending_plugin_cleanup
                        .insert(id.clone(), native.clone());
                    let yaml = serde_json::to_string(&item)?;
                    let adapter =
                        PluginAdapter::register(native, self.stop.child_token(), yaml.as_bytes())
                            .await
                            .map_err(invalid)?;
                    (bridge, adapter, item.clone())
                };
                let mut plugin = self
                    .initialize_plugin(
                        LoadedPlugin {
                            adapter,
                            _bridge: bridge,
                            services,
                            path,
                            library_digest,
                            priority: accepted_item["priority"].as_i64().unwrap_or(0),
                            config: accepted_item,
                            needs_recovery: false,
                            home: home.clone(),
                            provider: String::new(),
                            auth_providers: Vec::new(),
                            multi_auth_portal: false,
                            models: BTreeMap::new(),
                            management: None,
                        },
                        config,
                    )
                    .await?;
                if plugin.config != item {
                    plugin = self.reconfigure_plugin(&plugin, item, config).await?;
                }
                Ok(plugin)
            }
            .await;
            match initialized {
                Ok(mut plugin) => {
                    plugin.register_management(self.stop.child_token()).await;
                    for previous in previous
                        .iter_mut()
                        .filter(|previous| previous.adapter.native.id() == id)
                    {
                        previous.needs_recovery = false;
                        previous.adapter.set_available(false);
                    }
                    self.record_retained_plugin(state, &plugin);
                    staging.0.clear();
                    state.pending_plugin_cleanup.remove(&id);
                    if let Some(usage) = &usage {
                        usage.finish_usage_replacement(&id).await;
                    }
                    loaded.push(plugin);
                }
                Err(error) => {
                    // Release replacement resources before reopening the previous instance.
                    drop(staging);
                    if let Some(plugin) = state.pending_plugin_cleanup.get(&id) {
                        plugin.wait_shutdown().await;
                    }
                    state.pending_plugin_cleanup.remove(&id);
                    if let Some(index) = previous
                        .iter()
                        .position(|plugin| plugin.adapter.native.id() == id)
                    {
                        tracing::warn!(plugin=%id,%error,"plugin replacement failed; restoring previous configuration");
                        let replaced = previous.remove(index);
                        match self
                            .rollback_plugin_replacement(&replaced, priority, config)
                            .await
                        {
                            Ok(mut restored) => {
                                restored.register_management(self.stop.child_token()).await;
                                self.record_retained_plugin(state, &restored);
                                if let Some(usage) = &usage {
                                    usage.finish_usage_replacement(&id).await;
                                }
                                loaded.push(restored);
                            }
                            Err(error) => {
                                tracing::warn!(plugin=%id,%error,"plugin replacement rollback failed");
                                previous.push(replaced);
                            }
                        }
                    } else {
                        tracing::warn!(plugin=%id,%error,"plugin load failed");
                    }
                }
            }
        }
        loaded.sort_by(|a, b| {
            b.priority
                .cmp(&a.priority)
                .then_with(|| a.adapter.native.id().cmp(b.adapter.native.id()))
        });
        state.retired.retain(|plugin| {
            !plugin.needs_recovery
                && !previous.iter().any(|previous| {
                    previous.adapter.native.instance_id() == plugin.adapter.native.instance_id()
                })
        });
        state.retired.append(&mut previous);
        state.loaded = loaded;
        for plugin in &state.loaded {
            state.detached_plugins.remove(plugin.adapter.native.id());
        }
        if !state.plugin_cleanup_done && !state.loaded.is_empty() {
            state.plugin_cleanup_done = true;
            if let Err(error) = super::plugin_store::cleanup_unselected(
                config,
                state
                    .loaded
                    .iter()
                    .map(|plugin| (plugin.adapter.native.id(), plugin.path.as_path())),
            ) {
                tracing::warn!(%error,"failed to clean old plugin files");
            }
        }
        Ok(())
    }
    fn record_retained_plugin(&self, state: &mut Publication, plugin: &LoadedPlugin) {
        plugin.adapter.set_available(!plugin.needs_recovery);
        let instance = plugin.adapter.native.instance_id();
        state
            .loaded
            .retain(|entry| entry.adapter.native.instance_id() != instance);
        state
            .retired
            .retain(|entry| entry.adapter.native.instance_id() != instance);
        if !plugin.needs_recovery {
            state.loaded.retain(|entry| {
                if entry.adapter.native.id() != plugin.adapter.native.id() {
                    return true;
                }
                let mut retired = entry.clone();
                retired.needs_recovery = false;
                retired.adapter.set_available(false);
                state.retired.push(retired);
                false
            });
            for entry in &mut state.retired {
                if entry.adapter.native.id() == plugin.adapter.native.id() {
                    entry.needs_recovery = false;
                    entry.adapter.set_available(false);
                }
            }
        }
        if plugin.needs_recovery {
            state.retired.push(plugin.clone());
        } else {
            state.loaded.push(plugin.clone());
        }
        state.loaded.sort_by(|a, b| {
            b.priority
                .cmp(&a.priority)
                .then_with(|| a.adapter.native.id().cmp(b.adapter.native.id()))
        });
        self.publish_retained_plugins(state);
    }
    fn publish_retained_plugins(&self, state: &Publication) {
        let plugins: Arc<[Arc<PluginAdapter>]> = state
            .loaded
            .iter()
            .map(|plugin| plugin.adapter.clone())
            .collect();
        self.coordinator.set_plugins(plugins.clone());
        *self
            .plugins
            .write()
            .unwrap_or_else(|error| error.into_inner()) = plugins;
        *self
            .management_plugin_snapshot
            .write()
            .unwrap_or_else(|error| error.into_inner()) = state.loaded.clone();
        self.coordinator.clear_management_auth_plugins();
        for entry in state.loaded.iter().rev() {
            for provider in &entry.auth_providers {
                if let Err(error) = self
                    .coordinator
                    .register_plugin_auth_provider(provider.clone(), entry.adapter.clone())
                {
                    tracing::warn!(%error, "retained auth provider publication failed");
                }
            }
        }
    }
    async fn rollback_plugin_replacement(
        &self,
        previous: &LoadedPlugin,
        priority: i64,
        config: &Value,
    ) -> Result<LoadedPlugin> {
        let yaml = serde_json::to_vec(&previous.config)?;
        let restored = async {
            let (adapter, _) = previous
                .adapter
                .reconfigure(self.stop.child_token(), &yaml)
                .await;
            let mut plugin = previous.clone();
            plugin.adapter = adapter.map_err(invalid)?;
            plugin.needs_recovery = false;
            self.initialize_plugin(plugin, config).await
        }
        .await;
        let mut plugin = match restored {
            Ok(plugin) => plugin,
            Err(error) if !previous.needs_recovery && previous.adapter.is_active() => {
                tracing::warn!(plugin=previous.adapter.native.id(),%error,"plugin replacement rollback failed; keeping previous registration");
                previous.clone()
            }
            Err(error) => return Err(error),
        };
        // Replacement rollback restores accepted YAML, not the requested host priority.
        plugin.priority = priority;
        plugin.adapter = plugin.adapter.with_priority(plugin.priority);
        Ok(plugin)
    }

    async fn reconfigure_plugin(
        &self,
        previous: &LoadedPlugin,
        item: Value,
        config: &Value,
    ) -> Result<LoadedPlugin> {
        let yaml = serde_json::to_vec(&item)?;
        let (registration, accepted) = previous
            .adapter
            .reconfigure(self.stop.child_token(), &yaml)
            .await;
        let error = match registration {
            Ok(adapter) => {
                let mut plugin = previous.clone();
                plugin.adapter = adapter;
                plugin.priority = item["priority"].as_i64().unwrap_or(0);
                plugin.config = item;
                plugin.needs_recovery = false;
                match self.initialize_plugin(plugin, config).await {
                    Ok(plugin) => return Ok(plugin),
                    Err(error) => error,
                }
            }
            Err(error) if !accepted && !previous.needs_recovery && previous.adapter.is_active() => {
                tracing::warn!(plugin=previous.adapter.native.id(),%error,"plugin reconfigure rejected; keeping previous registration");
                return Ok(previous.clone());
            }
            Err(error) => invalid(error),
        };
        if previous.needs_recovery {
            return Err(error);
        }
        tracing::warn!(plugin=previous.adapter.native.id(),%error,"restoring previous plugin configuration");
        let yaml = serde_json::to_vec(&previous.config)?;
        let (adapter, _) = previous
            .adapter
            .reconfigure(self.stop.child_token(), &yaml)
            .await;
        let mut restored = previous.clone();
        restored.adapter = adapter.map_err(invalid)?;
        restored.needs_recovery = false;
        self.initialize_plugin(restored, config).await
    }

    async fn initialize_plugin(
        &self,
        mut plugin: LoadedPlugin,
        config: &Value,
    ) -> Result<LoadedPlugin> {
        let adapter = &plugin.adapter;
        let mut models = BTreeMap::new();
        let caps = &adapter.registration.capabilities;
        let mut catalog_provider = None;
        let has_provider = caps["model_provider"] == true;
        if has_provider || caps["model_registrar"] == true {
            let mut request =
                json!({"Plugin":adapter.registration.metadata,"multi_provider_models":true});
            let method = if has_provider {
                request["Host"] = self.plugin_host_summary(config);
                "model.static"
            } else {
                "model.register"
            };
            let result = adapter
                .invoke(self.stop.child_token(), method, request)
                .await
                .map_err(invalid)?;
            (catalog_provider, models) = plugin_registrations(&result)?;
        }
        let provider = if caps["executor"].as_bool() == Some(true) {
            if plugin.allows_static_models() && catalog_provider.is_some() {
                catalog_provider.clone().unwrap()
            } else {
                let result = adapter
                    .invoke(self.stop.child_token(), "executor.identifier", json!({}))
                    .await
                    .map_err(invalid)?;
                result["identifier"]
                    .as_str()
                    .map(|id| id.trim().to_lowercase())
                    .filter(|id| !id.is_empty())
                    .or(catalog_provider)
                    .ok_or_else(|| invalid("plugin executor returned an empty identifier"))?
            }
        } else {
            String::new()
        };
        let mut auth_providers = BTreeSet::new();
        if caps["auth_provider"].as_bool() == Some(true) {
            let identities = adapter
                .invoke(self.stop.child_token(), "auth.identifier", json!({}))
                .await
                .map_err(invalid)?;
            for id in identities["identifier"]
                .as_str()
                .into_iter()
                .chain(
                    identities["identifiers"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str),
                )
                .chain(
                    identities["entries"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|entry| entry["identifier"].as_str()),
                )
                .flat_map(|id| id.split(','))
            {
                if !id.trim().is_empty() {
                    auth_providers.insert(Arc::from(id.trim().to_lowercase()));
                }
            }
            plugin.multi_auth_portal = auth_providers.len() > 1;
            auth_providers.extend(
                identities["credential_providers"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .flat_map(|id| id.split(','))
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                    .map(|id| Arc::from(id.to_lowercase())),
            );
        }
        plugin.models = models;
        plugin.provider = provider;
        plugin.auth_providers = auth_providers.into_iter().collect();
        Ok(plugin)
    }
    fn plugin_host_summary(&self, config: &Value) -> Value {
        let auth_dir = self
            .authority
            .as_ref()
            .map(|authority| authority.auth_dir());
        json!(super::command_line::HostConfigSummary::from_config(
            config,
            &auth_dir
                .as_deref()
                .map(Path::to_string_lossy)
                .unwrap_or_default(),
        ))
    }
    async fn plugin_models(
        &self,
        state: &Publication,
        credential: &mut CredentialSnapshot,
        config: &Value,
    ) -> Result<Option<Models>> {
        use base64::Engine;
        let mut reconciled_replacement = false;
        'plugins: for plugin in &state.loaded {
            let caps = &plugin.adapter.registration.capabilities;
            let owns = plugin.provider == credential.provider.as_ref()
                || plugin
                    .auth_providers
                    .iter()
                    .any(|provider| provider == &credential.provider);
            if plugin.adapter.is_active()
                && plugin.allows_oauth_models()
                && caps["model_provider"].as_bool() == Some(true)
                && (owns || plugin.models.contains_key(credential.provider.as_ref()))
            {
                'models: loop {
                    let response = plugin.adapter.invoke_with_proxy(self.stop.child_token(), "model.for_auth", json!({"Plugin":plugin.adapter.registration.metadata,"AuthID":credential.id,"AuthProvider":credential.provider,"StorageJSON":base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&credential.metadata)?),"Metadata":credential.metadata,"Attributes":credential.attributes,"Host":self.plugin_host_summary(config)}), &credential.proxy_url).await.map_err(invalid)?;
                    if response
                        .get("Provider")
                        .or_else(|| response.get("provider"))
                        .and_then(Value::as_str)
                        .is_some_and(|provider| {
                            !provider.trim().is_empty()
                                && !provider.trim().eq_ignore_ascii_case(&credential.provider)
                        })
                    {
                        continue 'plugins;
                    }
                    let models = decode_plugin_models(
                        response
                            .get("Models")
                            .or_else(|| response.get("models"))
                            .unwrap_or(&Value::Null),
                    )?;
                    if let Some(update) =
                        response.get("AuthUpdate").filter(|value| !value.is_null())
                        && let Some((mut candidate, storage)) =
                            plugin_model_auth_update(credential, update)?
                    {
                        let file_backed = credential
                            .attributes
                            .get("source_backend")
                            .is_some_and(|source| source == "file")
                            && !["plugin_virtual", "runtime_only"].iter().any(|key| {
                                candidate.attribute(key).trim().eq_ignore_ascii_case("true")
                            });
                        if !file_backed {
                            *credential = candidate;
                            return Ok(Some(publish_credential_models(
                                models, config, credential, true,
                            )));
                        }
                        let files = self
                            .credentials
                            .as_ref()
                            .ok_or_else(|| invalid("auth persistence unavailable"))?;
                        let original = Arc::new(credential.clone());
                        let mut storage = if storage.iter().all(u8::is_ascii_whitespace) {
                            BTreeMap::new()
                        } else {
                            serde_json::from_slice::<Option<BTreeMap<String, Value>>>(&storage)?
                                .unwrap_or_default()
                        };
                        candidate
                            .metadata
                            .insert("disabled".into(), json!(candidate.disabled));
                        storage.extend(candidate.metadata.clone());
                        let updates = serde_json::to_value(storage)?;
                        let refreshed = files.refresh(original, |_| async { Ok(updates) }).await?;
                        if refreshed.refresh_outcome.as_ref().is_some_and(|outcome| {
                            !outcome.upstream
                                && !outcome.outer_renewed
                                && !outcome.siwc_renewed
                                && outcome.outer_rejection.is_none()
                                && outcome.siwc_rejection.is_none()
                        }) {
                            if reconciled_replacement {
                                return Err(RuntimeError::StaleCredential);
                            }
                            let mut replacement = (*refreshed).clone();
                            replacement.id = credential.id.clone();
                            replacement.registration_epoch = credential.registration_epoch;
                            replacement.credential_version = credential
                                .credential_version
                                .checked_add(1)
                                .ok_or_else(|| {
                                    RuntimeError::Invalid("credential version overflow".into())
                                })?;
                            replacement.generation = credential.generation;
                            replacement.refresh_outcome = None;
                            *credential = replacement;
                            reconciled_replacement = true;
                            continue 'models;
                        }
                        for (key, value) in &mut candidate.metadata {
                            if let Some(saved) = refreshed.metadata.get(key) {
                                *value = saved.clone();
                            }
                        }
                        if let Some(digest) = refreshed.attributes.get("source_sha256") {
                            candidate
                                .attributes
                                .insert("source_sha256".into(), digest.clone());
                        }
                        *credential = candidate;
                    }
                    return Ok(Some(publish_credential_models(
                        models, config, credential, true,
                    )));
                }
            }
        }
        Ok(None)
    }
}

impl Application {
    async fn apply_home(&self, client: Arc<HomeClient>, config: Arc<Config>) -> Result<()> {
        let mut state = self.home_plugins.lock().await;
        let node_id = self
            .node_config
            .value
            .pointer("/home/node-id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        self.finalize_home_plugins(&mut state, &client, node_id)
            .await?;
        let busy = self
            .publication
            .lock()
            .await
            .loaded
            .iter()
            .map(|p| p.adapter.native.id().to_owned())
            .collect();
        let work = state
            .sync
            .stage(&config.value, &client, &self.transport, &busy, &self.stop)
            .await?;
        let mut active = (*config).clone();
        active.value["plugins"]["store-auth"] = Value::Null;
        let config = Arc::new(active);
        state.pending = Some(PendingHomePlugins {
            config,
            work,
            published: false,
            next_task: 0,
        });
        self.finalize_home_plugins(&mut state, &client, node_id)
            .await
    }

    async fn finalize_home_plugins(
        &self,
        state: &mut HomePluginState,
        client: &Arc<HomeClient>,
        node_id: &str,
    ) -> Result<()> {
        let Some(pending) = state.pending.as_mut() else {
            return Ok(());
        };
        let config = &pending.config;
        let work = &mut pending.work;
        if !pending.published {
            self.publish_with_home(config.clone(), Some(client.clone()))
                .await?;
            let loaded: BTreeSet<_> = self
                .plugins
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .map(|p| p.native.id().to_owned())
                .collect();
            for report in &mut work.reports {
                if !work.mark_load {
                    continue;
                }
                report["phase"] = json!("load");
                let mut errors = Vec::new();
                for plugin in report["plugins"].as_array_mut().unwrap() {
                    let id = plugin["id"].as_str().unwrap_or("");
                    if loaded.contains(id) {
                        plugin["load_status"] = json!("loaded");
                    } else {
                        let message = format!("home plugins: plugin {id} installed but not loaded");
                        plugin["load_status"] = json!("failed");
                        plugin["error"] = json!(message);
                        errors.push(message);
                    }
                }
                super::home_plugins::finish(
                    report,
                    (!errors.is_empty()).then(|| errors.join("; ")),
                );
            }
            state.sync.pending = Some((work.key.clone(), std::mem::take(&mut work.reports).into()));
            pending.published = true;
        }
        loop {
            // ACK the cached report before advancing; the remaining tasks keep their staged config.
            state.sync.finalize(client, node_id, &self.stop).await?;
            let Some(task) = work.tasks.get(pending.next_task) else {
                state.pending = None;
                return Ok(());
            };
            let id = task["plugin_id"].as_str().unwrap_or("").trim();
            let mut report = super::home_plugins::report("plugin-delete", "delete");
            report["task_id"] = task["id"].clone();
            let deletion = async {
                let paths =
                    super::home_plugins::files(&super::home_plugins::root(&config.value)?, id)?;
                if !paths.is_empty() {
                    {
                        let mut state = self.publication.lock().await;
                        for plugin in state.loaded.iter().chain(&state.retired) {
                            if plugin.adapter.native.id() == id {
                                plugin.adapter.native.shutdown();
                            }
                        }
                        if let Some(plugin) = state
                            .loaded
                            .iter()
                            .find(|plugin| plugin.adapter.native.id() == id)
                        {
                            let source = (plugin.path.clone(), plugin.library_digest);
                            state.detached_plugins.insert(id.to_owned(), source);
                        }
                        state
                            .loaded
                            .retain(|plugin| plugin.adapter.native.id() != id);
                        state
                            .retired
                            .retain(|plugin| plugin.adapter.native.id() != id);
                        *self
                            .management_plugin_snapshot
                            .write()
                            .unwrap_or_else(|e| e.into_inner()) = state.loaded.clone();
                    }
                    // Publish the detach without rediscovering an artifact whose unlink may fail.
                    self.publish_runtime(config.clone(), Some(client.clone()), false)
                        .await?;
                }
                for (_, path) in &paths {
                    if self.stop.is_cancelled() {
                        return Err(invalid("plugin task cancelled"));
                    }
                    match std::fs::remove_file(path) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.into()),
                    }
                }
                Result::<_>::Ok(paths)
            }
            .await;
            let mut status = json!({"id":id});
            match deletion {
                Ok(paths) => {
                    status["install_status"] = json!(if paths.is_empty() {
                        "missing"
                    } else {
                        "deleted"
                    });
                    if let Some((_, path)) = paths.first() {
                        status["path"] = json!(path);
                    }
                    super::home_plugins::finish(&mut report, None);
                }
                Err(err) => {
                    status["install_status"] = json!("failed");
                    status["error"] = json!(err.to_string());
                    super::home_plugins::finish(&mut report, Some(err.to_string()));
                }
            }
            report["plugins"] = json!([status]);
            state.sync.pending = Some((work.key.clone(), [report].into()));
            pending.next_task += 1;
        }
    }
}

fn plugin_model_auth_update(
    credential: &CredentialSnapshot,
    update: &Value,
) -> Result<Option<(CredentialSnapshot, Vec<u8>)>> {
    let mut update = update.clone();
    if let Some(fields) = update.as_object_mut() {
        fields.retain(|_, value| !value.is_null());
        if let Some(attributes) = fields.get_mut("Attributes").and_then(Value::as_object_mut) {
            for value in attributes.values_mut().filter(|value| value.is_null()) {
                *value = Value::String(String::new());
            }
        }
    }
    let data: super::command_line::AuthData = serde_json::from_value(update)?;
    let next_refresh = data
        .next_refresh_after
        .as_deref()
        .map(chrono::DateTime::parse_from_rfc3339)
        .transpose()
        .map_err(invalid)?
        .filter(|time| (time.timestamp(), time.timestamp_subsec_nanos()) != (-62_135_596_800, 0));
    if [
        &data.provider,
        &data.id,
        &data.file_name,
        &data.label,
        &data.prefix,
        &data.proxy_url,
    ]
    .into_iter()
    .all(|text| text.trim().is_empty())
        && !data.disabled
        && data.storage_json.is_empty()
        && data.metadata.as_ref().is_none_or(serde_json::Map::is_empty)
        && data.attributes.as_ref().is_none_or(BTreeMap::is_empty)
        && next_refresh.is_none()
    {
        return Ok(None);
    }
    let mut candidate = credential.clone();
    let now = chrono::Utc::now();
    candidate.created_at = Some(now);
    candidate.updated_at = Some(now);
    if !data.provider.trim().is_empty() {
        candidate.provider = Arc::from(data.provider.trim().to_lowercase());
    }
    for (field, value) in [
        (&mut candidate.file_name, data.file_name),
        (&mut candidate.label, data.label),
        (&mut candidate.prefix, data.prefix),
        (&mut candidate.proxy_url, data.proxy_url),
    ] {
        if !value.trim().is_empty() {
            *field = Arc::from(value.trim());
        }
    }
    let storage = serde_json::from_slice::<Value>(&data.storage_json).ok();
    if let Some(metadata) = data.metadata {
        candidate.metadata.extend(metadata);
    }
    if let Some(attributes) = data.attributes {
        candidate.attributes.extend(attributes);
    }
    let path = credential.attribute("path").trim();
    if !path.is_empty() {
        for (key, value) in [("path", path), ("source", path), ("source_backend", "file")] {
            if candidate.attribute(key).is_empty() {
                candidate.attributes.insert(key.into(), value.into());
            }
        }
    }
    if candidate.attribute("source").is_empty() && !candidate.file_name.is_empty() {
        candidate
            .attributes
            .insert("source".into(), candidate.file_name.to_string());
    }
    if let Some(portal) = ["oauth_provider", "portal"]
        .into_iter()
        .find_map(|key| {
            candidate
                .attributes
                .get(key)
                .map(String::as_str)
                .into_iter()
                .chain(candidate.metadata.get(key).and_then(Value::as_str))
                .map(str::trim)
                .find(|value| !value.is_empty())
                .map(str::to_lowercase)
        })
        .or_else(|| {
            ["oauth_provider", "portal"].into_iter().find_map(|key| {
                storage
                    .as_ref()
                    .and_then(|storage| storage.get(key))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_lowercase)
            })
        })
    {
        candidate
            .attributes
            .insert("oauth_provider".into(), portal.clone());
        candidate
            .metadata
            .insert("oauth_provider".into(), json!(portal));
    }
    if let Some(time) = next_refresh {
        candidate
            .attributes
            .insert("next_refresh_after".into(), time.to_rfc3339());
    }
    candidate.disabled = data.disabled;
    candidate.status = Arc::from(if data.disabled { "disabled" } else { "active" });
    candidate
        .metadata
        .insert("type".into(), json!(candidate.provider));
    Ok(Some((candidate, data.storage_json)))
}

fn select_plugin_models(
    plugins: &[LoadedPlugin],
    native: &BTreeMap<ProviderId, Arc<ProviderExecutor>>,
    mut claimed_models: BTreeSet<Arc<str>>,
) -> (
    BTreeMap<String, Models>,
    Vec<Vec<Arc<ModelInfo>>>,
    BTreeMap<ProviderId, usize>,
    BTreeMap<String, Models>,
) {
    let mut additions: BTreeMap<String, Vec<Arc<ModelInfo>>> = BTreeMap::new();
    let mut catalogs: BTreeMap<String, Vec<Arc<ModelInfo>>> = BTreeMap::new();
    for plugin in plugins.iter().filter(|plugin| plugin.provider.is_empty()) {
        for (provider, models) in &plugin.models {
            if native.contains_key(provider.as_str()) {
                claimed_models.extend(models.iter().map(|model| model.id.clone()));
            }
            additions
                .entry(provider.clone())
                .or_default()
                .extend(models.iter().cloned());
            catalogs
                .entry(provider.clone())
                .or_default()
                .extend(models.iter().cloned());
        }
    }
    let mut selected = vec![Vec::new(); plugins.len()];
    let mut claimed_providers = BTreeSet::new();
    for (index, plugin) in plugins.iter().enumerate() {
        if plugin.provider.is_empty() || !plugin.allows_static_models() {
            continue;
        }
        let Some(models) = plugin.models.get(&plugin.provider) else {
            continue;
        };
        if native.contains_key(plugin.provider.as_str()) {
            additions
                .entry(plugin.provider.clone())
                .or_default()
                .extend(models.iter().cloned());
            catalogs
                .entry(plugin.provider.clone())
                .or_default()
                .extend(models.iter().cloned());
            continue;
        }
        if claimed_providers.contains(&plugin.provider) {
            continue;
        }
        for model in models.iter() {
            if claimed_models.insert(model.id.clone()) {
                selected[index].push(model.clone());
            }
        }
        if !selected[index].is_empty() {
            claimed_providers.insert(plugin.provider.clone());
        }
    }
    let mut bindings = BTreeMap::new();
    let mut seen_catalogs = BTreeSet::new();
    for (index, plugin) in plugins.iter().enumerate() {
        let allows_static = plugin.allows_static_models();
        if allows_static
            && plugin
                .models
                .get(&plugin.provider)
                .is_some_and(|models| !models.is_empty())
            && selected[index].is_empty()
        {
            continue;
        }
        for provider in plugin.executor_providers() {
            if !native.contains_key(provider) {
                bindings.entry(Arc::from(provider)).or_insert(index);
            }
        }
        if allows_static {
            if bindings.get(plugin.provider.as_str()) == Some(&index) {
                additions
                    .entry(plugin.provider.clone())
                    .or_default()
                    .extend(selected[index].iter().cloned());
                catalogs
                    .entry(plugin.provider.clone())
                    .or_default()
                    .extend(selected[index].iter().cloned());
            }
        } else {
            for (provider, models) in &plugin.models {
                if seen_catalogs.insert(provider.clone()) {
                    catalogs
                        .entry(provider.clone())
                        .or_default()
                        .extend(models.iter().cloned());
                    if plugin.adapter.registration.capabilities["model_provider"] != true {
                        additions
                            .entry(provider.clone())
                            .or_default()
                            .extend(models.iter().cloned());
                    }
                }
            }
        }
    }
    for (index, models) in selected.iter_mut().enumerate() {
        if bindings.get(plugins[index].provider.as_str()) != Some(&index) {
            models.clear();
        }
    }
    (
        additions
            .into_iter()
            .map(|(provider, models)| (provider, models.into()))
            .collect(),
        selected,
        bindings,
        catalogs
            .into_iter()
            .map(|(provider, models)| (provider, models.into()))
            .collect(),
    )
}

fn plugin_registrations(value: &Value) -> Result<(Option<String>, BTreeMap<String, Models>)> {
    use std::collections::btree_map::Entry;

    let entries = value
        .get("registrations")
        .or_else(|| value.get("Registrations"))
        .and_then(Value::as_array)
        .filter(|entries| !entries.is_empty())
        .map_or_else(|| std::slice::from_ref(value), Vec::as_slice);
    let mut first = None;
    let mut registrations = BTreeMap::<String, Vec<Arc<ModelInfo>>>::new();
    for entry in entries {
        let provider = entry
            .get("provider")
            .or_else(|| entry.get("Provider"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim();
        if provider.is_empty() {
            continue;
        }
        let models = decode_plugin_models(
            entry
                .get("models")
                .or_else(|| entry.get("Models"))
                .unwrap_or(&Value::Null),
        )?;
        if models.is_empty() {
            continue;
        }
        let provider = provider.to_lowercase();
        if first.is_none() {
            first = Some(provider.clone());
        }
        match registrations.entry(provider) {
            Entry::Vacant(entry) => {
                entry.insert(models);
            }
            Entry::Occupied(mut entry) => {
                let existing = entry.get_mut();
                let mut seen: BTreeSet<_> = existing.iter().map(|model| model.id.clone()).collect();
                existing.extend(
                    models
                        .into_iter()
                        .filter(|model| seen.insert(model.id.clone())),
                );
            }
        }
    }
    Ok((
        first,
        registrations
            .into_iter()
            .map(|(provider, models)| (provider, models.into()))
            .collect(),
    ))
}
fn decode_plugin_models(value: &Value) -> Result<Vec<Arc<ModelInfo>>> {
    if value.is_null() {
        return Ok(Vec::new());
    }
    let entries = value
        .as_array()
        .ok_or_else(|| RuntimeError::Invalid("plugin model catalog must be an array".into()))?;
    let mut models = Vec::with_capacity(entries.len());
    for entry in entries {
        if entry.is_null() {
            continue;
        }
        let mut entry = entry
            .as_object()
            .cloned()
            .ok_or_else(|| RuntimeError::Invalid("plugin model must be an object".into()))?;
        for (from, to) in [
            ("ID", "id"),
            ("Object", "object"),
            ("Created", "created"),
            ("OwnedBy", "owned_by"),
            ("Type", "type"),
            ("DisplayName", "display_name"),
            ("Name", "name"),
            ("Version", "version"),
            ("Description", "description"),
            ("InputTokenLimit", "input_token_limit"),
            ("OutputTokenLimit", "output_token_limit"),
            ("SupportedGenerationMethods", "supported_generation_methods"),
            ("ContextLength", "context_length"),
            ("MaxCompletionTokens", "max_completion_tokens"),
            ("SupportedParameters", "supported_parameters"),
            ("SupportedInputModalities", "supported_input_modalities"),
            ("SupportedOutputModalities", "supported_output_modalities"),
            ("Thinking", "thinking"),
        ] {
            if let Some(value) = entry.remove(from) {
                entry.insert(to.into(), value);
            }
        }
        if let Some(thinking) = entry.get_mut("thinking").and_then(Value::as_object_mut) {
            for (from, to) in [
                ("Min", "min"),
                ("Max", "max"),
                ("ZeroAllowed", "zero_allowed"),
                ("DynamicAllowed", "dynamic_allowed"),
                ("DisableType", "disable_type"),
                ("Levels", "levels"),
            ] {
                if let Some(value) = thinking.remove(from) {
                    thinking.insert(to.into(), value);
                }
            }
        }
        let user_defined = entry
            .remove("UserDefined")
            .or_else(|| entry.remove("user_defined"))
            .map(serde_json::from_value::<Option<bool>>)
            .transpose()?
            .flatten()
            .unwrap_or_default();
        if entry.get("id").is_none_or(Value::is_null) {
            continue;
        }
        let mut model: ModelInfo = serde_json::from_value(Value::Object(entry))?;
        let id = model.id.trim();
        if id.is_empty() {
            continue;
        }
        if id.len() != model.id.len() {
            model.id = Arc::from(id);
        }
        model.user_defined = user_defined;
        models.push(Arc::new(model));
    }
    Ok(models)
}

pub(crate) fn plugin_files(config: &Value) -> Result<Vec<(String, PathBuf, Value)>> {
    if config["plugins"]["enabled"].as_bool() != Some(true) {
        return Ok(Vec::new());
    }
    let mut files: Vec<_> = super::plugin_store::discover(config)?
        .into_iter()
        .filter(|(id, _)| config["plugins"]["configs"][id]["enabled"].as_bool() == Some(true))
        .map(|(id, (_, path))| {
            let item = config["plugins"]["configs"][&id].clone();
            (id, path, item)
        })
        .collect();
    files.sort_by(|a, b| {
        b.2["priority"]
            .as_i64()
            .unwrap_or(0)
            .cmp(&a.2["priority"].as_i64().unwrap_or(0))
            .then_with(|| a.0.cmp(&b.0))
    });
    Ok(files)
}
pub(crate) fn version_preferred(candidate: &str, current: &str) -> bool {
    if candidate.is_empty() {
        return false;
    }
    if current.is_empty() {
        return true;
    }
    let candidate_numbers = candidate
        .split('.')
        .map(str::parse::<i64>)
        .collect::<std::result::Result<Vec<_>, _>>();
    let current_numbers = current
        .split('.')
        .map(str::parse::<i64>)
        .collect::<std::result::Result<Vec<_>, _>>();
    if let (Ok(mut candidate), Ok(mut current)) = (candidate_numbers, current_numbers) {
        let len = candidate.len().max(current.len());
        candidate.resize(len, 0);
        current.resize(len, 0);
        candidate > current
    } else {
        candidate != current
    }
}

fn excluded_model(pattern: &str, model: &str) -> bool {
    let (pattern, model) = (pattern.as_bytes(), model.as_bytes());
    let (mut p, mut m, mut star, mut retry) = (0, 0, None, 0);
    while m < model.len() {
        if p < pattern.len() && pattern[p] == b'*' {
            star = Some(p + 1);
            retry = m;
            p += 1;
        } else if p < pattern.len() && pattern[p] == model[m] {
            p += 1;
            m += 1;
        } else if let Some(next) = star {
            retry += 1;
            m = retry;
            p = next;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}

#[cfg(test)]
mod publication_tests {
    use super::*;

    #[tokio::test]
    async fn kv_publication_reloads_disable_path_ttl_and_unavailable_state() {
        let root = tempfile::tempdir().unwrap();
        let auth_dir = root.path().join("auth");
        let path = root.path().join("config.yaml");
        let mut document = json!({"config-version":8,"server":{"port":8317,"kv-store":{"disabled":true}},"oauth":{"auth-dir":auth_dir},"requests":{"proxy-url":"http://127.0.0.1:0"}});
        let bytes = serde_json::to_vec(&document).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        let app = Application::open(
            Config::parse_yaml(&bytes).unwrap(),
            BackendConfig::Local {
                auth_dir: auth_dir.clone(),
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
        let handle = app.kv_lifecycle.handle();
        assert_eq!(handle.current().unwrap().path(), Path::new(""));
        assert!(!auth_dir.join("kv.db").exists());
        let now = Instant::now();
        app.signatures.put(
            Arc::from("auth"),
            "claude",
            "thinking",
            Arc::from("E".repeat(60)),
            now,
        );

        document["server"]["kv-store"] = json!({"disabled":false,"thought-signature-ttl":"2s"});
        app.management_commit_config(None, &serde_json::to_vec(&document).unwrap())
            .await
            .unwrap();
        app.reload().await.unwrap();
        assert_eq!(handle.current().unwrap().path(), auth_dir.join("kv.db"));
        assert!(auth_dir.join("kv.db").is_file());
        assert_eq!(app.signatures.ttl(), Duration::from_secs(2));
        assert!(
            app.signatures
                .get("auth", "claude", "thinking", now + Duration::from_secs(3))
                .is_none()
        );

        let explicit = root.path().join("explicit.db");
        document["server"]["kv-store"]["path"] = json!(explicit);
        app.management_commit_config(None, &serde_json::to_vec(&document).unwrap())
            .await
            .unwrap();
        app.reload().await.unwrap();
        assert_eq!(handle.current().unwrap().path(), explicit);
        let blocker = root.path().join("blocker");
        std::fs::write(&blocker, b"not a directory").unwrap();
        document["server"]["kv-store"]["path"] = json!(blocker.join("kv.db"));
        app.management_commit_config(None, &serde_json::to_vec(&document).unwrap())
            .await
            .unwrap();
        app.reload().await.unwrap();
        assert!(handle.current().is_err());

        document["server"]["kv-store"] = json!({"disabled":true});
        app.management_commit_config(None, &serde_json::to_vec(&document).unwrap())
            .await
            .unwrap();
        app.reload().await.unwrap();
        assert_eq!(handle.current().unwrap().path(), Path::new(""));
        assert_eq!(
            app.signatures.ttl(),
            crate::translate::common::signature::SIGNATURE_TTL
        );
        app.shutdown().await.unwrap();
        let mut app = match Arc::try_unwrap(app) {
            Ok(app) => app,
            Err(_) => panic!("shutdown retained application"),
        };
        let remote = Arc::new(Authority::S3(Arc::new(
            crate::runtime::backends::s3::S3Store::new(
                crate::runtime::backends::s3::S3Config {
                    endpoint: "https://example.invalid".into(),
                    bucket: "fixture".into(),
                    access_key: "fixture".into(),
                    secret_key: "fixture".into(),
                    region: "us-east-1".into(),
                    prefix: String::new(),
                    path_style: true,
                    local_path: root.path().join("mirror"),
                },
                app.transport.clone(),
            )
            .unwrap(),
        )));
        let mirror = remote.auth_dir();
        app.authority = Some(remote);
        let ignored_auth_dir = root.path().join("stored-other-host-auth");
        let mut config = Config::parse_yaml(
            &serde_json::to_vec(&json!({"port":8317,"auth-dir":ignored_auth_dir})).unwrap(),
        )
        .unwrap();
        assert!(app.publish_kv(&config, false).unwrap());
        assert_eq!(handle.current().unwrap().path(), mirror.join("kv.db"));
        assert!(!ignored_auth_dir.exists());
        config.value["kv-store"]["path"] = json!(explicit);
        assert!(app.publish_kv(&config, false).unwrap());
        assert_eq!(handle.current().unwrap().path(), explicit);
        handle.current().unwrap().close();
    }

    #[tokio::test]
    async fn removing_auth_closes_its_active_and_idle_codex_sockets_only() {
        use crate::core::RequestContext;
        use axum::{
            Router,
            extract::ws::{Message, WebSocketUpgrade},
            routing::get,
        };
        use std::sync::atomic::AtomicUsize;
        let (opened_tx, mut opened) = tokio::sync::mpsc::unbounded_channel();
        let (closed_tx, mut closed) = tokio::sync::mpsc::unbounded_channel();
        let connections = Arc::new(AtomicUsize::new(0));
        let count = connections.clone();
        let router = Router::new().route("/responses", get(move |ws: WebSocketUpgrade| {
            let index = count.fetch_add(1, Ordering::SeqCst);
            let opened = opened_tx.clone();
            let closed = closed_tx.clone();
            async move { ws.on_upgrade(move |mut socket| async move {
                let mut first = true;
                while let Some(Ok(message)) = socket.recv().await {
                    if matches!(message, Message::Close(_)) { break; }
                    if !matches!(message, Message::Text(_)) { continue; }
                    let event = if index == 2 {
                        json!({"type":"response.created","response":{"id":"active","model":"gpt-5.4"}})
                    } else {
                        json!({"type":"response.completed","response":{"id":format!("response-{index}"),"model":"gpt-5.4","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}})
                    };
                    if socket.send(Message::Text(event.to_string().into())).await.is_err() { break; }
                    if first { let _ = opened.send(index); first = false; }
                }
                let _ = closed.send(index);
            }) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("auth");
        std::fs::create_dir_all(&directory).unwrap();
        for name in ["removed.json", "kept.json"] {
            std::fs::write(
                directory.join(name),
                json!({"type":"codex","access_token":"fixture"}).to_string(),
            )
            .unwrap();
        }
        let bytes = serde_json::to_vec(
            &json!({"port":8317,"auth-dir":directory,"proxy-url":"http://127.0.0.1:0"}),
        )
        .unwrap();
        let path = root.path().join("config.yaml");
        std::fs::write(&path, &bytes).unwrap();
        let app = Application::open(
            Config::parse_yaml(&bytes).unwrap(),
            BackendConfig::Local {
                auth_dir: directory.clone(),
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
        let native = app
            .native_executors(&app.config.read().unwrap().value, None, true)
            .unwrap();
        let ProviderExecutor::Codex(provider) = native["codex"].as_ref() else {
            panic!("missing Codex")
        };
        let mut retained = None;
        let mut active = None;
        for (index, name) in [(0, "removed.json"), (1, "kept.json"), (2, "removed.json")] {
            let mut credential = (*app.scheduler.credential(name).unwrap()).clone();
            credential.attributes.extend(BTreeMap::from([
                ("api_key".into(), "fixture".into()),
                ("base_url".into(), base.clone()),
                ("websockets".into(), "true".into()),
            ]));
            credential.proxy_url = Arc::from("direct");
            let credential = Arc::new(credential);
            let context = Arc::new(RequestContext {
                request_id: uuid::Uuid::new_v4(),
                trace_id: Arc::from("auth-removal"),
                access: Default::default(),
                client_metadata: Default::default(),
                scope: Default::default(),
                requested_model: Arc::from("gpt-5.4"),
                route: Arc::from("/v1/responses"),
                source_format: Arc::from("openai-response"),
                target_format: Arc::from("codex-websocket"),
                session_id: None,
                parent_session_id: None,
                execution_session_id: Some(Arc::from(format!("session-{index}"))),
                translation_hooks: None,
                caller_scope: Arc::from("caller"),
                client_key_hash: None,
                request_capture: None,
                http_log: None,
                plugin_nested_execution: None,
                antigravity_credits: false,
            });
            let request = providers::codex::request_from_value(
                "gpt-5.4",
                bytes::Bytes::from_static(br#"{"input":"hello"}"#),
                Arc::from("openai-response"),
                Arc::from("openai-response"),
                true,
            );
            let prepared = provider
                .prepare(
                    request,
                    credential.clone(),
                    context.clone(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let response = provider
                .execute(
                    prepared,
                    credential.clone(),
                    context.clone(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert_eq!(opened.recv().await.unwrap(), index);
            if index == 2 {
                active = Some(response);
            } else {
                axum::body::to_bytes(response.body, 1 << 20).await.unwrap();
            }
            if index == 1 {
                retained = Some((credential, context));
            }
        }
        std::fs::remove_file(directory.join("removed.json")).unwrap();
        app.reload().await.unwrap();
        assert!(app.scheduler.credential("removed.json").is_none());
        let mut removed = BTreeSet::new();
        for _ in 0..2 {
            removed.insert(
                tokio::time::timeout(Duration::from_secs(2), closed.recv())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        assert_eq!(removed, BTreeSet::from([0, 2]));
        let (credential, context) = retained.unwrap();
        let request = providers::codex::request_from_value(
            "gpt-5.4",
            bytes::Bytes::from_static(br#"{"input":"next","previous_response_id":"response-1"}"#),
            Arc::from("openai-response"),
            Arc::from("openai-response"),
            true,
        );
        let prepared = provider
            .prepare(
                request,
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
        axum::body::to_bytes(response.body, 1 << 20).await.unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 3);
        drop(active);
        provider.close_auth_execution_sessions("kept.json");
        app.shutdown().await.unwrap();
        server.abort();
    }
}
