use crate::{
    config::Config, core::coordinator::Coordinator, logging::Logger,
    plugin::adapters::PluginAdapter, registry::catalog::Catalogs,
};
use std::sync::{Arc, RwLock};

pub struct PublicState {
    pub coordinator: Arc<Coordinator>,
    pub logger: Arc<Logger>,
    pub config: Arc<RwLock<Arc<Config>>>,
    pub catalogs: Arc<Catalogs>,
    pub home: Option<Arc<crate::home::lifecycle::HomeRuntime>>,
    pub plugins: Arc<RwLock<Arc<[Arc<PluginAdapter>]>>>,
}
