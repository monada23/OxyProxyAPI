use super::RuntimeError;
use crate::{
    config::Config,
    plugin::{
        HostDispatcher, HostServices, NativePlugin,
        adapters::PluginAdapter,
        stream::{StreamBridge, StreamRegistry},
    },
    transport::{Transport, TransportConfig},
};
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
};
use tokio_util::sync::CancellationToken;

type Dispatch = Arc<RwLock<Option<Arc<HostDispatcher>>>>;
struct Entry {
    path: PathBuf,
    library_digest: [u8; 32],
    item: Value,
    adapter: Arc<PluginAdapter>,
    bridge: Arc<StreamBridge>,
    dispatch: Dispatch,
}
#[derive(Default)]
pub struct BootstrapPlugins {
    entries: Mutex<Vec<Entry>>,
    registry: Arc<StreamRegistry>,
}
impl BootstrapPlugins {
    pub async fn load(path: &Path, cancel: &CancellationToken) -> Arc<Self> {
        use sha2::Digest;
        let config = match std::fs::read(path) {
            Ok(bytes) => match Config::parse_yaml(&bytes) {
                Ok(config) => config,
                Err(error) => {
                    eprintln!("failed to parse plugin bootstrap config: {error}");
                    Config::parse_yaml(b"{}\n").expect("empty mapping is valid")
                }
            },
            Err(error) => {
                if error.kind() != std::io::ErrorKind::NotFound {
                    eprintln!("failed to read plugin bootstrap config: {error}");
                }
                Config::parse_yaml(b"{}\n").expect("empty mapping is valid")
            }
        };
        let bootstrap = Arc::new(Self::default());
        let files = match super::super::assembly::plugin_files(&config.value) {
            Ok(files) => files,
            Err(error) => {
                eprintln!("failed to load bootstrap plugins: {error}");
                return bootstrap;
            }
        };
        let services = match Transport::new(TransportConfig::default())
            .map_err(|error| error.to_string())
            .and_then(|transport| {
                HostServices::bootstrap(Arc::new(config.value.clone()), Arc::new(transport))
            }) {
            Ok(services) => services,
            Err(error) => {
                eprintln!("failed to initialize bootstrap host: {error}");
                return bootstrap;
            }
        };
        let registry = bootstrap.registry.clone();
        for (id, path, item) in files {
            let dispatch: Dispatch = Arc::new(RwLock::new(Some(services.dispatcher())));
            let target = dispatch.clone();
            let dispatcher: Arc<HostDispatcher> = Arc::new(move |context, method, bytes| {
                let live = target
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                    .ok_or_else(|| "plugin host is closed".to_owned())?;
                live(context, method, bytes)
            });
            let bridge = StreamBridge::with_registry(
                tokio::runtime::Handle::current(),
                dispatcher,
                registry.clone(),
            );
            let loaded = async {
                let library_digest = sha2::Sha256::digest(std::fs::read(&path)?).into();
                let native =
                    NativePlugin::load(Arc::<str>::from(id.as_str()), &path, bridge.dispatcher())
                        .map_err(invalid)?;
                match PluginAdapter::register(
                    native.clone(),
                    cancel.child_token(),
                    &serde_json::to_vec(&item)?,
                )
                .await
                {
                    Ok(adapter) => Ok((adapter, library_digest)),
                    Err(error) => {
                        native.shutdown();
                        Err(invalid(error))
                    }
                }
            }
            .await;
            match loaded {
                Ok((adapter, library_digest)) => bootstrap
                    .entries
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(Entry {
                        path,
                        library_digest,
                        item,
                        adapter,
                        bridge,
                        dispatch,
                    }),
                Err(error) => eprintln!("failed to load bootstrap plugin {id}: {error}"),
            }
        }
        bootstrap
    }
    pub fn stream_registry(&self) -> Arc<StreamRegistry> {
        self.registry.clone()
    }
    pub fn adapters(&self) -> Vec<Arc<PluginAdapter>> {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|entry| entry.adapter.clone())
            .collect()
    }
    pub fn take(
        &self,
        id: &str,
        path: &Path,
        library_digest: &[u8; 32],
        services: &Arc<HostServices>,
    ) -> Option<(Arc<PluginAdapter>, Arc<StreamBridge>, Value)> {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let index = entries.iter().position(|entry| {
            entry.adapter.native.id() == id
                && entry.path == path
                && entry.library_digest == *library_digest
        })?;
        let entry = entries.remove(index);
        *entry.dispatch.write().unwrap_or_else(|e| e.into_inner()) = Some(services.dispatcher());
        entry.adapter.native.bind_services(services);
        Some((entry.adapter, entry.bridge, entry.item))
    }
    pub fn close(&self) {
        for entry in self
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
        {
            entry.adapter.native.shutdown();
        }
    }
}
impl Drop for BootstrapPlugins {
    fn drop(&mut self) {
        self.close();
    }
}
fn invalid(error: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Invalid(error.to_string())
}
