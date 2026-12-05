//! Concrete application ownership, independent of listeners and HTTP adapters.
//! MIT: assembly behavior follows CLIProxyAPI at core::UPSTREAM_REVISION.
pub mod auth_management;
mod config_management;
mod inflight;
mod plugin_management;
mod read_management;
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
        ConfigService, HostServices, adapters::PluginAdapter, kv::KvService, stream::StreamBridge,
    },
    providers::{self, ProviderExecutor},
    registry::{
        ModelInfo, ModelRegistry, ThinkingSupport,
        catalog::{Catalogs, Models},
    },
    runtime::{
        InstanceLock, Result, RuntimeError, RuntimeTasks,
        backends::{Authority, BackendConfig},
        credentials::{self, Credentials, RefreshJournal},
        kv::BoltStore,
        wsrelay,
    },
    scheduler::{AffinityConfig, RebindPolicy, RetryConfig, Scheduler, SchedulerConfig, Strategy},
    store::{CredentialInfo, Inventory, ProviderInfo, Store},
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
    home: Option<Arc<HomeClient>>,
    provider: String,
    auth_providers: Vec<ProviderId>,
    models: BTreeMap<String, Models>,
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
struct Publication {
    credentials: BTreeMap<Arc<str>, Arc<CredentialSnapshot>>,
    epochs: BTreeMap<Arc<str>, u64>,
    executors: BTreeSet<ProviderId>,
    loaded: Vec<LoadedPlugin>,
    retired: Vec<LoadedPlugin>,
    revision: u64,
    source_config: Option<Arc<Config>>,
    source_credentials: Vec<CredentialSnapshot>,
    home: Option<Arc<HomeClient>>,
}

/// The caller stops accepting requests before shutdown. Handles remain reusable by
/// management and protocol adapters; none of them owns a listener or a second runtime.
pub struct Application {
    pub config_manager: Option<Arc<ConfigManager>>,
    pub config: Arc<RwLock<Arc<Config>>>,
    pub authority: Option<Arc<Authority>>,
    pub credentials: Option<Arc<Credentials>>,
    pub catalogs: Arc<Catalogs>,
    pub registry: Arc<ModelRegistry>,
    pub scheduler: Arc<Scheduler>,
    pub coordinator: Arc<Coordinator>,
    pub transport: Arc<Transport>,
    pub logger: Arc<Logger>,
    pub app_logger: Arc<AppLogger>,
    pub tasks: Arc<RuntimeTasks>,
    pub store: Option<Arc<Store>>,
    pub plugins: Arc<RwLock<Arc<[Arc<PluginAdapter>]>>>,
    pub home: Option<Arc<HomeRuntime>>,
    pub relay: Arc<wsrelay::Manager>,
    pub tunnel: Arc<super::tunnel::Hub>,
    instance_lock: Mutex<Option<InstanceLock>>,
    kv: Option<Arc<BoltStore>>,
    home_plugins: AsyncMutex<super::home_plugins::HomePlugins>,
    signatures: Arc<SignatureCache>,
    refresh_journal: Option<Arc<RefreshJournal>>,
    publication: AsyncMutex<Publication>,
    workers: Mutex<JoinSet<Result<()>>>,
    stop: CancellationToken,
    closing: AtomicBool,
    shutdown: AsyncMutex<Option<std::result::Result<(), String>>>,
    reload_gate: AsyncMutex<()>,
    catalog_refresh: AsyncMutex<()>,
    bootstrap_plugins: Mutex<Option<Arc<super::process::bootstrap::BootstrapPlugins>>>,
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
        let (instance_lock, store, kv, refresh_journal) = if let Some(authority) = &authority {
            let database = authority.auth_dir().join("oxyproxy.sqlite3");
            // Store owns the ledger lock; keep application ownership separate, not a second lock of that file.
            let lock =
                InstanceLock::acquire(&authority.auth_dir().join("oxyproxy-runtime.sqlite3"))?;
            let kv = Arc::new(BoltStore::open(&authority.auth_dir().join("kv.db"))?);
            let journal = Arc::new(authority.refresh_journal()?);
            let store = Store::open(database).map_err(storage)?;
            (Some(lock), Some(store), Some(kv), Some(journal))
        } else {
            (None, None, None, None)
        };
        let catalogs = Arc::new(Catalogs::embedded().map_err(invalid)?);
        let registry = Arc::new(ModelRegistry::default());
        let scheduler = Arc::new(Scheduler::new(scheduler_config(&config.value)));
        let tasks = Arc::new(RuntimeTasks::default());
        let current_config = Arc::new(config);
        let coordinator = Arc::new(Coordinator::new(
            current_config.clone(),
            scheduler.clone(),
            registry.clone(),
            store.clone(),
            tasks.clone(),
        ));
        if let Some(credentials) = &credentials {
            coordinator.set_credentials(credentials.clone());
        }
        let home = initial_home
            .as_ref()
            .map(|client| Arc::new(HomeRuntime::new(client.clone(), options.shutdown_timeout)));
        let directory = options.log_directory.clone().unwrap_or_else(|| {
            resolve_log_directory(
                None,
                authority
                    .as_ref()
                    .map(|authority| authority.auth_dir())
                    .unwrap_or(Path::new(".")),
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
        let app = Arc::new(Self {
            config_manager,
            config: Arc::new(RwLock::new(current_config.clone())),
            authority,
            credentials,
            catalogs,
            registry,
            scheduler,
            coordinator,
            transport,
            logger,
            app_logger,
            tasks,
            store,
            plugins: Arc::new(RwLock::new(Arc::from([]))),
            home,
            relay: wsrelay::Manager::new(wsrelay::Options::default()),
            tunnel: super::tunnel::Hub::new(),
            instance_lock: Mutex::new(instance_lock),
            kv,
            refresh_journal,
            signatures: Arc::new(SignatureCache::default()),
            home_plugins: AsyncMutex::new(super::home_plugins::HomePlugins::default()),
            publication: AsyncMutex::new(Publication::default()),
            workers: Mutex::new(JoinSet::new()),
            stop: CancellationToken::new(),
            closing: AtomicBool::new(false),
            shutdown: AsyncMutex::new(None),
            reload_gate: AsyncMutex::new(()),
            catalog_refresh: AsyncMutex::new(()),
            bootstrap_plugins: Mutex::new(bootstrap_plugins),
            options,
            node_config,
        });
        crate::logging::tracing::bind_process_tracing(app.app_logger.clone(), app.config.clone());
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

    /// Reload the authoritative backend snapshot, never an alternate state directory.
    pub async fn reload(&self) -> Result<()> {
        let _reload = self.reload_gate.lock().await;
        let config = if let Some(home) = self.current_home() {
            home_overlay(
                &self.node_config,
                &home.get_config(&self.stop).await.map_err(invalid)?,
            )?
        } else if let Some(manager) = &self.config_manager {
            manager.snapshot().map_err(invalid)?.config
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
        let mut state = self.publication.lock().await;
        if self.closing.load(Ordering::Acquire) {
            return Err(RuntimeError::Invalid("application is shutting down".into()));
        }
        let mut credentials = if self.authority.is_some() {
            credentials::synthesize_config(&config.value)?
        } else {
            Vec::new()
        };
        if let Some(files) = &self.credentials {
            files.scan()?;
            credentials.extend(
                files
                    .snapshot()
                    .iter()
                    .map(|credential| (**credential).clone()),
            );
        }
        let same_home = match (&home, &state.home) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if same_home
            && state.source_config.as_deref() == Some(config.as_ref())
            && self.management_plugin_sources_current(&state, &config.value)?
            && credentials.len() == state.source_credentials.len()
            && credentials
                .iter()
                .zip(&state.source_credentials)
                .all(|(a, b)| same_credential(a, b))
        {
            return Ok(());
        }
        let source_credentials = credentials.clone();
        let native = self.native_executors(&config.value, home.clone())?;
        let _scheduler_reload = self.coordinator.begin_plugin_scheduler_reload();
        self.configure_plugins(&mut state, &config.value, home.clone())
            .await?;
        self.synthesize_plugin_auth_files(&state, &mut credentials, &config.value)
            .await?;
        // Static executors have their own runtime identity; a catalog alone grants nothing.
        if self.home.is_none() {
            for plugin in &state.loaded {
                if !plugin.provider.is_empty()
                    && !native.contains_key(plugin.provider.as_str())
                    && plugin.adapter.registration.capabilities["executor_model_scope"].as_str()
                        != Some("oauth")
                {
                    if let Some(models) = plugin
                        .models
                        .get(&plugin.provider)
                        .filter(|models| !models.is_empty())
                    {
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
                        credentials.push(credential);
                    }
                }
            }
        }
        let mut registrations = Vec::with_capacity(credentials.len());
        for credential in &mut credentials {
            let models = credential_models(&self.catalogs, &config.value, credential);
            let models = self
                .plugin_models(&state, credential, models, &config.value)
                .await?;
            credential.models = models.iter().map(|model| model.id.clone()).collect();
            if let Some(previous) = state.credentials.get(&credential.id) {
                credential.registration_epoch = previous.registration_epoch;
                credential.generation = credential.generation.max(previous.generation);
                credential.credential_version = previous.credential_version;
                if !same_credential(credential, previous) {
                    credential.generation =
                        previous.generation.checked_add(1).ok_or_else(|| {
                            RuntimeError::Invalid("credential generation overflow".into())
                        })?;
                    credential.credential_version =
                        previous.credential_version.checked_add(1).ok_or_else(|| {
                            RuntimeError::Invalid("credential version overflow".into())
                        })?;
                }
            } else {
                credential.generation = credential.generation.max(1);
                credential.credential_version = credential.credential_version.max(1);
            }
            registrations.push((credential.id.clone(), models));
        }
        let validator = Scheduler::default();
        validator
            .replace(credentials.iter().cloned().map(Arc::new).collect())
            .map_err(invalid)?;
        let mut executor_ids: BTreeSet<ProviderId> = native.keys().cloned().collect();
        for plugin in &state.loaded {
            if !plugin.provider.is_empty() {
                executor_ids.insert(Arc::from(plugin.provider.as_str()));
            }
        }
        let published_providers: BTreeSet<_> = executor_ids
            .iter()
            .cloned()
            .chain(
                state
                    .loaded
                    .iter()
                    .flat_map(|plugin| plugin.auth_providers.iter().cloned()),
            )
            .chain(
                credentials
                    .iter()
                    .filter(|auth| auth.attributes.contains_key("auth_plugin_id"))
                    .map(|auth| auth.provider.clone()),
            )
            .collect();
        if let Some(store) = &self.store {
            let keys: Vec<_> = config.value["api-keys"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(|key| (key.to_owned(), None))
                .collect();
            store
                .upsert_config_keys(keys, chrono::Utc::now().timestamp())
                .await
                .map_err(storage)?;
            store
                .set_inventory(Inventory {
                    providers: published_providers
                        .iter()
                        .map(|provider| ProviderInfo {
                            provider_id: provider.to_string(),
                            display_name: provider.to_string(),
                        })
                        .collect(),
                    credentials: credentials
                        .iter()
                        .filter(|credential| published_providers.contains(&credential.provider))
                        .map(|credential| CredentialInfo {
                            credential_id: credential.id.to_string(),
                            provider_id: credential.provider.to_string(),
                            name: credential.label.to_string(),
                            auth_index: credential.auth_index.to_string(),
                        })
                        .collect(),
                })
                .await
                .map_err(storage)?;
        }
        // Remove stale explicit plugin bindings too, not merely global executor identities.
        for provider in &state.executors {
            self.coordinator.remove_executor(provider);
        }
        for plugin in &state.loaded {
            if !plugin.provider.is_empty() {
                self.coordinator.register_plugin_executor(
                    Arc::from(plugin.provider.as_str()),
                    plugin.adapter.clone(),
                    plugin._bridge.clone(),
                    Arc::from("openai"),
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
        state.credentials = active;
        state.executors = executor_ids;
        state.source_config = Some(config.clone());
        state.source_credentials = source_credentials;
        state.home = home;
        state.revision += 1;
        let plugins: Arc<[Arc<PluginAdapter>]> = state
            .loaded
            .iter()
            .map(|plugin| plugin.adapter.clone())
            .collect();
        self.coordinator.set_plugins(plugins.clone());
        self.coordinator.clear_management_auth_plugins();
        for plugin in &state.loaded {
            for provider in &plugin.auth_providers {
                self.coordinator
                    .register_plugin_auth_provider(provider.clone(), plugin.adapter.clone())
                    .map_err(invalid)?;
            }
        }
        *self.plugins.write().unwrap_or_else(|e| e.into_inner()) = plugins;
        for plugin in &state.loaded {
            plugin
                .services
                .config
                .publish(Arc::new(config.value.clone()));
        }
        self.coordinator.set_config(config.clone());
        let directory = self.options.log_directory.clone().unwrap_or_else(|| {
            resolve_log_directory(
                None,
                self.authority
                    .as_ref()
                    .map(|authority| authority.auth_dir())
                    .unwrap_or(Path::new(".")),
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
        *self.config.write().unwrap_or_else(|e| e.into_inner()) = config;
        Ok(())
    }

    fn native_executors(
        &self,
        config: &Value,
        home: Option<Arc<HomeClient>>,
    ) -> Result<BTreeMap<ProviderId, Arc<ProviderExecutor>>> {
        let config = Arc::new(config.clone());
        let state = match (&home, &self.kv) {
            (Some(home), _) => providers::claude::ClaudeState::Home(home.clone()),
            (None, Some(kv)) => providers::claude::ClaudeState::Local(kv.clone()),
            _ => {
                return Err(RuntimeError::Invalid(
                    "no authoritative provider state".into(),
                ));
            }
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
        let mut antigravity = providers::antigravity::AntigravityProvider::new(
            self.transport.clone(),
            self.credentials.clone(),
            config.clone(),
            self.catalogs.clone(),
            home.clone(),
        );
        if let Some(kv) = &self.kv {
            antigravity = antigravity.with_local_kv(kv.clone());
        }
        let mut out = BTreeMap::new();
        out.insert(
            Arc::from("claude"),
            Arc::new(ProviderExecutor::Claude(claude())),
        );
        out.insert(
            Arc::from("codex"),
            Arc::new(ProviderExecutor::Codex(
                providers::codex::CodexProvider::new(
                    self.transport.clone(),
                    self.credentials.clone(),
                    self.refresh_journal.clone(),
                    config.clone(),
                    self.catalogs.clone(),
                    home.clone(),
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
        out.insert(
            Arc::from("xai"),
            Arc::new(ProviderExecutor::Xai(providers::xai::XaiProvider::new(
                self.transport.clone(),
                config.clone(),
                self.catalogs.clone(),
                home.clone(),
            ))),
        );
        out.insert(
            Arc::from("copilot"),
            Arc::new(ProviderExecutor::Copilot(
                providers::copilot::CopilotProvider::new(
                    self.transport.clone(),
                    self.credentials.clone(),
                    config.clone(),
                    self.catalogs.clone(),
                    home.clone(),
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
                                if let Some(authority) = &app.authority { authority.save_cooldown_state(&records).await?; }
                            }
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
            self.spawn(async move {
                home.run(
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
                .await
                .map_err(invalid)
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
            let cleaner = self.logger.start_cleaner(self.stop.clone());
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
        let mut failure = None;
        // Quiesce callback admission before draining; native images remain owned until EOF/settlement.
        let quiescing: Vec<_> = {
            let publication = self.publication.lock().await;
            publication
                .loaded
                .iter()
                .chain(&publication.retired)
                .map(|plugin| (plugin.adapter.clone(), plugin.services.clone()))
                .collect()
        };
        for (adapter, services) in &quiescing {
            if adapter.native.is_closed() {
                continue;
            }
            services.close_instance(&adapter.native);
            match tokio::time::timeout(
                self.options.shutdown_timeout,
                adapter.invoke(CancellationToken::new(), "plugin.quiesce", json!({})),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(plugin=adapter.native.id(), %error,"plugin quiesce failed")
                }
                Err(error) => {
                    failure.get_or_insert_with(|| invalid(error));
                }
            }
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
        self.coordinator.clear_home();
        self.app_logger.home.stop().await;
        let mut publication = self.publication.lock().await;
        let mut loaded = std::mem::take(&mut publication.loaded);
        publication.retired.append(&mut loaded);
        for plugin in &publication.retired {
            if plugin.adapter.native.is_closed() {
                continue;
            }
            plugin.services.close_instance(&plugin.adapter.native);
            match tokio::time::timeout(
                self.options.shutdown_timeout,
                plugin
                    .adapter
                    .invoke(CancellationToken::new(), "plugin.shutdown", json!({})),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    failure.get_or_insert_with(|| invalid(error));
                }
                Err(error) => {
                    failure.get_or_insert_with(|| invalid(error));
                }
            }
            plugin.adapter.native.shutdown();
        }
        publication.retired.clear();
        self.coordinator.set_plugins(Arc::from([]));
        *self.plugins.write().unwrap_or_else(|e| e.into_inner()) = Arc::from([]);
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
        if let Some(kv) = &self.kv {
            kv.close();
        }
        if let Some(store) = &self.store {
            if let Err(error) = store.shutdown().await {
                failure.get_or_insert_with(|| storage(error));
            }
        }
        self.instance_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        *done = Some(
            failure
                .as_ref()
                .map_or(Ok(()), |error| Err(error.to_string())),
        );
        failure.map_or(Ok(()), Err)
    }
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
fn storage(error: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Storage(error.to_string())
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
        transient_error_cooldown: config
            .get("transient-error-cooldown")
            .and_then(Value::as_u64)
            .map(Duration::from_secs),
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
    let channel = match credential.provider.as_ref() {
        "codex" => match credential
            .attributes
            .get("plan_type")
            .map(String::as_str)
            .unwrap_or("free")
        {
            "pro" => "codex-pro",
            "plus" => "codex-plus",
            "team" | "business" | "enterprise" => "codex-team",
            _ => "codex-free",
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
        .filter(|models| !models.is_empty())
    {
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
            if id.is_empty() {
                continue;
            }
            let mut model = catalogs
                .lookup_in(name, channel)
                .as_deref()
                .cloned()
                .unwrap_or_else(|| ModelInfo {
                    object: Arc::from("model"),
                    owned_by: credential.provider.clone(),
                    kind: credential.provider.clone(),
                    ..Default::default()
                });
            model.id = Arc::from(id);
            model.user_defined = true;
            if let Some(thinking) = entry.get("thinking") {
                model.thinking = serde_json::from_value(thinking.clone()).ok();
            }
            if credential.provider.starts_with("openai-compatible-")
                && model.thinking.is_none()
                && entry["image"].as_bool() != Some(true)
            {
                model.thinking = Some(ThinkingSupport {
                    levels: vec!["low".into(), "medium".into(), "high".into()],
                    ..Default::default()
                });
            }
            if name != id {
                model.metadata.insert("source_model_id".into(), json!(name));
            }
            models.push(Arc::new(model));
        }
    } else {
        models.extend(catalogs.models(channel).iter().cloned());
    }
    let oauth = credential
        .attributes
        .get("auth_kind")
        .is_some_and(|kind| kind == "oauth");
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
    if oauth {
        if let Some(aliases) = config["oauth-model-alias"][credential.provider.as_ref()].as_array()
        {
            let mut aliased = Vec::new();
            for model in models {
                let entries: Vec<_> = aliases
                    .iter()
                    .filter(|alias| {
                        alias["name"]
                            .as_str()
                            .is_some_and(|name| name.eq_ignore_ascii_case(&model.id))
                            && alias["alias"]
                                .as_str()
                                .is_some_and(|alias| !alias.trim().is_empty())
                    })
                    .collect();
                if entries.is_empty()
                    || entries
                        .iter()
                        .any(|entry| entry["fork"].as_bool() == Some(true))
                {
                    aliased.push(model.clone());
                }
                for entry in entries {
                    let mut alias = (*model).clone();
                    alias.id = Arc::from(entry["alias"].as_str().unwrap().trim());
                    alias
                        .metadata
                        .insert("oauth_alias_source".into(), json!(model.id));
                    aliased.push(Arc::new(alias));
                }
            }
            models = aliased;
        }
    }
    prefix_models(models, credential, config)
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

impl Application {
    async fn configure_plugins(
        &self,
        state: &mut Publication,
        config: &Value,
        home: Option<Arc<HomeClient>>,
    ) -> Result<()> {
        use sha2::Digest;
        let files = plugin_files(config)?;
        let mut previous = state.loaded.clone();
        let mut loaded = Vec::new();
        let mut staging = PluginStaging(Vec::new());
        let bootstrap = self
            .bootstrap_plugins
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        for (id, path, item) in files {
            let library_digest: [u8; 32] = sha2::Sha256::digest(std::fs::read(&path)?).into();
            if let Some(index) = previous.iter().position(|plugin| {
                plugin.adapter.native.id() == id
                    && !plugin.adapter.native.is_closed()
                    && plugin.library_digest == library_digest
                    && plugin.path == path
                    && plugin.config == item
                    && match (&plugin.home, &home) {
                        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                        (None, None) => true,
                        _ => false,
                    }
            }) {
                let plugin = previous.remove(index);
                plugin.services.config.publish(Arc::new(config.clone()));
                loaded.push(plugin);
                continue;
            }
            let config_service = match &self.authority {
                Some(authority) => ConfigService::new(Arc::new(config.clone()), authority.clone()),
                None => ConfigService::home(Arc::new(config.clone())),
            };
            let kv = match (&self.kv, home.clone()) {
                (_, Some(home)) => KvService::Home(home),
                (Some(kv), None) => KvService::Local(kv.clone()),
                _ => {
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
            let adopted = bootstrap
                .as_ref()
                .and_then(|bootstrap| bootstrap.take(&id, &path, &item, &services));
            let (native, bridge, adapter) = if let Some((adapter, bridge)) = adopted {
                (adapter.native.clone(), bridge, adapter)
            } else {
                let (native, bridge) =
                    match services.load_plugin(Arc::<str>::from(id.as_str()), &path) {
                        Ok(loaded) => loaded,
                        Err(error) if home.is_some() => {
                            tracing::warn!(plugin=%id,%error,"Home plugin load failed");
                            continue;
                        }
                        Err(error) => return Err(invalid(error)),
                    };
                let yaml = serde_json::to_string(&item)?;
                let adapter = match PluginAdapter::register(
                    native.clone(),
                    self.stop.child_token(),
                    yaml.as_bytes(),
                )
                .await
                {
                    Ok(adapter) => adapter,
                    Err(error) => {
                        native.shutdown();
                        return Err(invalid(error));
                    }
                };
                (native, bridge, adapter)
            };
            staging.0.push(native.clone());
            let initialized = async {
            let mut models = BTreeMap::new();
            let caps = &adapter.registration.capabilities;
            if caps["model_provider"].as_bool() == Some(true)
                || caps["model_registrar"].as_bool() == Some(true)
            {
                let method = if caps["model_provider"].as_bool() == Some(true) {
                    "model.static"
                } else {
                    "model.register"
                };
                let result = adapter.invoke(self.stop.child_token(), method, json!({"Plugin":adapter.registration.metadata,"Host":self.plugin_host_summary(config),"multi_provider_models":true})).await.map_err(invalid)?;
                models = plugin_registrations(&result)?;
            }
            let provider = if caps["executor"].as_bool() == Some(true) {
                let result = adapter
                    .invoke(self.stop.child_token(), "executor.identifier", json!({}))
                    .await
                    .map_err(invalid)?;
                result["identifier"]
                    .as_str()
                    .filter(|id| !id.trim().is_empty())
                    .map(|id| id.trim().to_lowercase())
                    .ok_or_else(|| {
                        RuntimeError::Invalid("plugin executor returned an empty identifier".into())
                    })?
            } else {
                String::new()
            };
            let mut auth_providers = BTreeSet::new();
            if caps["auth_provider"].as_bool() == Some(true) {
                let identities = adapter
                    .invoke(self.stop.child_token(), "auth.identifier", json!({}))
                    .await
                    .map_err(invalid)?;
                if let Some(id) = identities["identifier"]
                    .as_str()
                    .filter(|id| !id.trim().is_empty())
                {
                    auth_providers.insert(Arc::from(id.trim().to_lowercase()));
                }
                for id in identities["identifiers"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .chain(
                        identities["credential_providers"]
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
                {
                    if !id.trim().is_empty() {
                        auth_providers.insert(Arc::from(id.trim().to_lowercase()));
                    }
                }
            }
            Ok(LoadedPlugin {
                adapter,
                _bridge: bridge,
                services,
                path,
                library_digest,
                config: item,
                home: home.clone(),
                provider,
                auth_providers: auth_providers.into_iter().collect(),
                models,
            })
            }.await;
            match initialized {
                Ok(plugin) => loaded.push(plugin),
                Err(error) if home.is_some() => {
                    native.shutdown();
                    tracing::warn!(plugin=%id,%error,"Home plugin registration failed");
                }
                Err(error) => {
                    native.shutdown();
                    return Err(error);
                }
            }
        }
        if home.is_some() {
            for plugin in &previous {
                if !plugin.adapter.native.is_closed() {
                    let _ = plugin
                        .adapter
                        .invoke(self.stop.child_token(), "plugin.quiesce", json!({}))
                        .await;
                    let _ = plugin
                        .adapter
                        .invoke(self.stop.child_token(), "plugin.shutdown", json!({}))
                        .await;
                    plugin.adapter.native.shutdown();
                }
            }
        }
        state.retired.append(&mut previous);
        state.loaded = loaded;
        staging.0.clear();
        Ok(())
    }
    fn plugin_host_summary(&self, config: &Value) -> Value {
        json!({"AuthDir":self.authority.as_ref().map(|authority| authority.auth_dir().to_string_lossy().into_owned()).unwrap_or_default(),"ProxyURL":config["proxy-url"].as_str().unwrap_or(""),"ForceModelPrefix":boolean(config,"force-model-prefix"),"OAuthModelAlias":config["oauth-model-alias"],"ExcludedModels":config["oauth-excluded-models"]})
    }
    async fn plugin_models(
        &self,
        state: &Publication,
        credential: &mut CredentialSnapshot,
        baseline: Models,
        config: &Value,
    ) -> Result<Models> {
        use base64::Engine;
        let mut models = baseline.to_vec();
        for plugin in &state.loaded {
            let caps = &plugin.adapter.registration.capabilities;
            let owns = plugin.provider == credential.provider.as_ref();
            if caps["model_provider"].as_bool() == Some(true)
                && (owns || plugin.models.contains_key(credential.provider.as_ref()))
            {
                let response = plugin.adapter.invoke(self.stop.child_token(), "model.for_auth", json!({"Plugin":plugin.adapter.registration.metadata,"AuthID":credential.id,"AuthProvider":credential.provider,"StorageJSON":base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&credential.metadata)?),"Metadata":credential.metadata,"Attributes":credential.attributes,"Host":self.plugin_host_summary(config)})).await.map_err(invalid)?;
                if let Some(entries) = response.get("Models").or_else(|| response.get("models")) {
                    models = decode_plugin_models(entries)?;
                }
                if let Some(encoded) = response
                    .get("AuthUpdate")
                    .and_then(|update| update.get("StorageJSON"))
                    .and_then(Value::as_str)
                    .filter(|encoded| !encoded.is_empty())
                {
                    let bytes = base64::engine::general_purpose::STANDARD
                        .decode(encoded)
                        .map_err(invalid)?;
                    let value: Value = serde_json::from_slice(&bytes)?;
                    let files = self.credentials.as_ref().ok_or_else(|| {
                        RuntimeError::Invalid(
                            "Home does not expose physical auth persistence".into(),
                        )
                    })?;
                    if credential.file_name.is_empty() {
                        return Err(RuntimeError::Invalid(
                            "config credential cannot persist a plugin auth update".into(),
                        ));
                    }
                    let original = Arc::new(credential.clone());
                    let mut candidate = credential.clone();
                    candidate.metadata = serde_json::from_value(value)?;
                    let refreshed = files
                        .refresh_candidate(original, move |_| async move { Ok(candidate) })
                        .await?;
                    *credential = (*refreshed).clone();
                }
            }
            if let Some(static_models) = plugin.models.get(credential.provider.as_ref()) {
                models.extend(static_models.iter().cloned());
            }
        }
        // Native models were already prefixed. Plugin additions receive the same namespace policy.
        let mut unique = BTreeMap::new();
        for model in models {
            unique.entry(model.id.clone()).or_insert(model);
        }
        Ok(unique.into_values().collect())
    }
}

impl Application {
    async fn apply_home(&self, client: Arc<HomeClient>, config: Arc<Config>) -> Result<()> {
        let mut sync = self.home_plugins.lock().await;
        let node_id = self
            .node_config
            .value
            .pointer("/home/node-id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        sync.finalize(&client, node_id, &self.stop).await?;
        let busy = self
            .publication
            .lock()
            .await
            .loaded
            .iter()
            .map(|p| p.adapter.native.id().to_owned())
            .collect();
        let mut work = sync
            .stage(&config.value, &client, &self.transport, &busy, &self.stop)
            .await?;
        let mut active = (*config).clone();
        active.value["plugins"]["store-auth"] = Value::Null;
        let config = Arc::new(active);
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
            super::home_plugins::finish(report, (!errors.is_empty()).then(|| errors.join("; ")));
        }
        sync.pending = Some((work.key, work.reports.into()));
        for task in &work.tasks {
            let id = task["plugin_id"].as_str().unwrap_or("").trim();
            let mut report = super::home_plugins::report("plugin-delete", "delete");
            report["task_id"] = task["id"].clone();
            let deletion = async {
                let paths =
                    super::home_plugins::files(&super::home_plugins::root(&config.value)?, id)?;
                if !paths.is_empty() {
                    let mut state = self.publication.lock().await;
                    if let Some(index) = state
                        .loaded
                        .iter()
                        .position(|plugin| plugin.adapter.native.id() == id)
                    {
                        let plugin = state.loaded[index].clone();
                        plugin.services.close_instance(&plugin.adapter.native);
                        plugin
                            .adapter
                            .invoke(self.stop.child_token(), "plugin.quiesce", json!({}))
                            .await
                            .map_err(invalid)?;
                        plugin
                            .adapter
                            .invoke(self.stop.child_token(), "plugin.shutdown", json!({}))
                            .await
                            .map_err(invalid)?;
                        plugin.adapter.native.shutdown();
                        let plugin = state.loaded.remove(index);
                        state.retired.push(plugin);
                    }
                    state.source_config = None;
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
            sync.pending.as_mut().unwrap().1.push_back(report);
        }
        if !work.tasks.is_empty() {
            self.publish_with_home(config, Some(client.clone())).await?;
        }
        sync.finalize(&client, node_id, &self.stop).await
    }
}

fn plugin_registrations(value: &Value) -> Result<BTreeMap<String, Models>> {
    let mut registrations = BTreeMap::new();
    if let Some(entries) = value
        .get("registrations")
        .or_else(|| value.get("Registrations"))
        .and_then(Value::as_array)
        .filter(|entries| !entries.is_empty())
    {
        for entry in entries {
            let provider = entry
                .get("provider")
                .or_else(|| entry.get("Provider"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_lowercase();
            if provider.is_empty() {
                return Err(RuntimeError::Invalid(
                    "plugin catalog provider is empty".into(),
                ));
            }
            registrations.insert(
                provider,
                decode_plugin_models(
                    entry
                        .get("models")
                        .or_else(|| entry.get("Models"))
                        .unwrap_or(&Value::Null),
                )?
                .into(),
            );
        }
    } else {
        let provider = value
            .get("Provider")
            .or_else(|| value.get("provider"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_lowercase();
        let models = decode_plugin_models(
            value
                .get("Models")
                .or_else(|| value.get("models"))
                .unwrap_or(&Value::Null),
        )?;
        if !provider.is_empty() {
            registrations.insert(provider, models.into());
        } else if !models.is_empty() {
            return Err(RuntimeError::Invalid(
                "plugin catalog provider is empty".into(),
            ));
        }
    }
    Ok(registrations)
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
        let model: ModelInfo = serde_json::from_value(Value::Object(entry))?;
        if model.id.trim().is_empty() {
            return Err(RuntimeError::Invalid(
                "plugin model identity is empty".into(),
            ));
        }
        models.push(Arc::new(model));
    }
    Ok(models)
}

pub(crate) fn plugin_files(config: &Value) -> Result<Vec<(String, PathBuf, Value)>> {
    if config["plugins"]["enabled"].as_bool() != Some(true) {
        return Ok(Vec::new());
    }
    let directory = config["plugins"]["dir"]
        .as_str()
        .filter(|dir| !dir.trim().is_empty())
        .unwrap_or("plugins");
    let root = resolve_auth_dir(directory)?;
    let os = if cfg!(target_os = "macos") {
        "darwin"
    } else if cfg!(windows) {
        "windows"
    } else {
        std::env::consts::OS
    };
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        arch => arch,
    };
    let extension = if cfg!(target_os = "macos") {
        "dylib"
    } else if cfg!(windows) {
        "dll"
    } else {
        "so"
    };
    let mut selected: BTreeMap<String, (String, PathBuf)> = BTreeMap::new();
    for directory in [root.join(os).join(arch), root] {
        let entries = match std::fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        let mut paths = Vec::new();
        for entry in entries {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                paths.push(entry.path());
            }
        }
        paths.sort();
        for path in paths {
            if !path
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case(extension))
            {
                continue;
            }
            let name = path
                .file_stem()
                .and_then(|name| name.to_str())
                .unwrap_or("");
            let (id, version) = name
                .rsplit_once("-v")
                .filter(|(id, version)| valid_plugin_id(id) && valid_plugin_version(version))
                .unwrap_or((name, ""));
            if !valid_plugin_id(id) {
                continue;
            }
            let item = &config["plugins"]["configs"][id];
            if item["enabled"].as_bool() != Some(true) {
                continue;
            }
            let desired = item["store"]["version"]
                .as_str()
                .or_else(|| item["store"]["release-tag"].as_str())
                .unwrap_or("")
                .trim()
                .trim_start_matches(['v', 'V']);
            if !desired.is_empty() && version != desired {
                continue;
            }
            if selected
                .get(id)
                .is_none_or(|(previous, _)| version_preferred(version, previous))
            {
                selected.insert(id.into(), (version.into(), path));
            }
        }
    }
    let mut files: Vec<_> = selected
        .into_iter()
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
fn valid_plugin_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}
fn valid_plugin_version(version: &str) -> bool {
    !version.is_empty()
        && version.as_bytes()[0].is_ascii_digit()
        && version
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'+' | b'-'))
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
