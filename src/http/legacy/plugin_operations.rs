//! Source-compatible standalone plugin management; Home never has a local substitute.
//! MIT: management/{plugins,plugin_store,plugin_quota}.go at core::UPSTREAM_REVISION.
use super::LegacyOperation;
use crate::{
    core::CredentialSnapshot,
    plugin::adapters::PluginAdapter,
    runtime::{
        RuntimeError,
        assembly::Application,
        plugin_store::{self, PluginStore, text},
    },
};
use axum::body::{Body, to_bytes};
use base64::{Engine, engine::general_purpose::STANDARD};
use http::{Request, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Weak},
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct NativeCache {
    adapter: Weak<PluginAdapter>,
    supported: Option<Vec<String>>,
}
impl NativeCache {
    pub(super) fn refresh(&mut self, plugin: &Arc<PluginAdapter>) {
        if self.adapter.as_ptr() != Arc::as_ptr(plugin) {
            *self = Self {
                adapter: Arc::downgrade(plugin),
                ..Self::default()
            };
        }
    }
}
pub struct PluginOperations {
    pub(super) application: Arc<Application>,
    update: Mutex<()>,
    pub(super) native: Mutex<BTreeMap<usize, NativeCache>>,
    store: PluginStore,
}
impl PluginOperations {
    pub fn new(application: Arc<Application>) -> Self {
        Self {
            application,
            update: Mutex::new(()),
            native: Mutex::new(BTreeMap::new()),
            store: PluginStore::default(),
        }
    }
    pub fn with_store_registry(application: Arc<Application>, registry: String) -> Self {
        Self {
            store: PluginStore::with_registry(registry),
            ..Self::new(application)
        }
    }
    pub async fn handle(
        &self,
        operation: LegacyOperation,
        request: Request<Body>,
    ) -> Result<Response<Body>, Request<Body>> {
        use LegacyOperation::*;
        if !matches!(
            operation,
            ListPlugins
                | ListPluginStore
                | InstallPluginFromStore
                | DeletePlugin
                | PatchPluginEnabled
                | GetPluginConfig
                | PutPluginConfig
                | PatchPluginConfig
                | GetPluginQuota
                | FetchPluginQuota
                | ResetPluginQuota
                | GetQuotaProviders
                | FetchCredentialQuota
                | ResetCredentialQuota
                | APICall
        ) {
            return Err(request);
        }
        if self.application.home.is_some() || self.application.current_home().is_some() {
            return Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Body::empty())
                .unwrap());
        }
        if operation == APICall {
            return Ok(api_call(&self.application, request).await);
        }
        if operation == ListPlugins {
            return Ok(self
                .list_plugins(request.uri().path().starts_with("/v8/"))
                .await);
        }
        if operation == ListPluginStore {
            return Ok(self
                .list_store(&query(request.uri().query(), "refresh"))
                .await);
        }
        if operation == GetQuotaProviders {
            return Ok(self.quota_providers().await);
        }
        if matches!(operation, FetchCredentialQuota | ResetCredentialQuota) {
            return Ok(self.credential_quota(operation, request, None).await);
        }
        let path = request.uri().path();
        let id = if operation == InstallPluginFromStore {
            path.strip_prefix("/v0/management/plugin-store/")
                .or_else(|| path.strip_prefix("/v8/management/plugins/store/"))
        } else {
            path.split("/plugins/").nth(1)
        }
        .and_then(|path| path.split('/').next())
        .unwrap_or("");
        let id = percent_decode(id).trim().to_owned();
        if matches!(
            operation,
            GetPluginQuota | FetchPluginQuota | ResetPluginQuota
        ) {
            return Ok(self.credential_quota(operation, request, Some(&id)).await);
        }
        if !plugin_store::valid_id(&id) {
            return Ok(error(400, "invalid_plugin_id", "invalid plugin id"));
        }
        let _update = if matches!(operation, GetPluginConfig) {
            None
        } else {
            Some(self.update.lock().await)
        };
        Ok(match operation {
            GetPluginConfig => {
                let Some(manager) = self.application.config_manager.as_ref() else {
                    return Ok(error(
                        500,
                        "config_read_failed",
                        "configuration manager unavailable",
                    ));
                };
                let snapshot = match manager.snapshot() {
                    Ok(snapshot) => snapshot,
                    Err(failure) => {
                        return Ok(error(500, "config_read_failed", failure.to_string()));
                    }
                };
                let config = &snapshot.config;
                if let Some(item) = config.value["plugins"]["configs"].get(&id) {
                    let document = match crate::config::Config::document_value(&snapshot.bytes) {
                        Ok(document) => document,
                        Err(failure) => {
                            return Ok(error(
                                500,
                                "plugin_config_encode_failed",
                                failure.to_string(),
                            ));
                        }
                    };
                    let raw = &document["plugins"]["configs"][&id];
                    json_response(
                        200,
                        if raw.is_object() {
                            raw.clone()
                        } else {
                            let mut object = serde_json::Map::new();
                            if let Some(enabled) =
                                item.get("enabled").filter(|value| value.is_boolean())
                            {
                                object.insert("enabled".into(), enabled.clone());
                            }
                            if let Some(priority) = item
                                .get("priority")
                                .filter(|value| value.as_i64().is_some_and(|value| value != 0))
                            {
                                object.insert("priority".into(), priority.clone());
                            }
                            Value::Object(object)
                        },
                    )
                } else if self.registered(&id).await {
                    json_response(200, json!({}))
                } else {
                    match plugin_store::plugin_path(&config.value, &id) {
                        Ok(Some(_)) => json_response(200, json!({})),
                        Ok(None) => error(404, "plugin_not_found", "plugin not found"),
                        Err(failure) => error(500, "plugin_discovery_failed", failure.to_string()),
                    }
                }
            }
            PutPluginConfig | PatchPluginConfig | PatchPluginEnabled => {
                let body = match json_body(request).await {
                    Ok(value) => value,
                    Err(response) => return Ok(response),
                };
                let (body, merge) = if operation == PatchPluginEnabled {
                    let Some(enabled) = body["enabled"].as_bool() else {
                        return Ok(error(400, "invalid_body", "enabled is required"));
                    };
                    (json!({"enabled":enabled}), true)
                } else {
                    if !body.is_object() {
                        return Ok(error(400, "invalid_body", "body must be a JSON object"));
                    }
                    (body, operation == PatchPluginConfig)
                };
                if let Some(value) = body
                    .get("enabled")
                    .filter(|value| !value.is_null() && !value.is_boolean())
                {
                    return Ok(error(
                        400,
                        "invalid_config",
                        format!("cannot decode {value} as bool"),
                    ));
                }
                if body
                    .get("priority")
                    .is_some_and(|value| !value.is_null() && value.as_i64().is_none())
                {
                    return Ok(error(400, "invalid_config", "priority must be an integer"));
                }
                match self
                    .application
                    .management_save_plugin_config(&id, Some(&body), merge)
                    .await
                {
                    Ok(()) => json_response(200, json!({"status":"ok"})),
                    Err(failure) => error(500, "config_save_failed", failure.to_string()),
                }
            }
            DeletePlugin => self.delete_plugin(&id).await,
            InstallPluginFromStore => self.install_plugin(&id, request).await,
            _ => unreachable!(),
        })
    }
    fn saved_config(&self) -> Result<crate::config::Config, Response<Body>> {
        self.application
            .config_manager
            .as_ref()
            .ok_or_else(|| {
                error(
                    500,
                    "config_read_failed",
                    "configuration manager unavailable",
                )
            })?
            .snapshot()
            .map(|snapshot| snapshot.config)
            .map_err(|failure| error(500, "config_read_failed", failure.to_string()))
    }
    async fn registered(&self, id: &str) -> bool {
        self.application
            .management_plugins()
            .await
            .iter()
            .any(|plugin| plugin.adapter.native.id() == id)
    }
    async fn list_plugins(&self, v8: bool) -> Response<Body> {
        let config = match self.saved_config() {
            Ok(config) => config,
            Err(response) => return response,
        };
        let root = match plugin_store::directory(&config.value) {
            Ok(root) => root,
            Err(failure) => return error(500, "plugin_directory_invalid", failure.to_string()),
        };
        let files = match plugin_store::discover(&config.value) {
            Ok(files) => files,
            Err(failure) => return error(500, "plugin_discovery_failed", failure.to_string()),
        };
        let mut entries = BTreeMap::new();
        for (id, (_, path)) in files {
            let mut entry = empty_entry(&id);
            entry["path"] = json!(path);
            entries.insert(id, entry);
        }
        if let Some(configs) = config.value["plugins"]["configs"].as_object() {
            for (id, item) in configs {
                let entry = entries.entry(id.clone()).or_insert_with(|| empty_entry(id));
                entry["configured"] = json!(true);
                entry["enabled"] = json!(item["enabled"] == true);
            }
        }
        let registered = self.application.management_plugins().await;
        self.prune_cache(
            &registered
                .iter()
                .map(|plugin| plugin.adapter.native.instance_id())
                .collect(),
        )
        .await;
        for plugin in registered {
            let adapter = &plugin.adapter;
            let id = adapter.native.id();
            let entry = entries.entry(id.into()).or_insert_with(|| empty_entry(id));
            entry["registered"] = json!(true);
            if v8 {
                entry["priority"] = json!(plugin.priority);
            }
            let metadata = &adapter.registration.metadata;
            let fields = config_fields(metadata);
            entry["logo"] = json!(meta_text(metadata, "Logo", "logo"));
            entry["config_fields"] = Value::Array(fields.clone());
            entry["metadata"] = json!({"name":meta_text(metadata,"Name","name"),"version":meta_text(metadata,"Version","version"),"author":meta_text(metadata,"Author","author"),"github_repository":meta_text(metadata,"GitHubRepository","github_repository"),"logo":meta_text(metadata,"Logo","logo"),"config_fields":fields});
            let caps = &adapter.registration.capabilities;
            let supports_auth = caps["auth_provider"] == true;
            entry["supports_oauth"] = json!(supports_auth);
            if supports_auth && adapter.is_active() {
                if let Ok(info) = invoke(adapter, "auth.identifier", json!({})).await {
                    let (identifiers, auth_entries) = auth_identifiers(&info);
                    entry["oauth_provider"] =
                        json!(identifiers.first().cloned().unwrap_or_default());
                    if !identifiers.is_empty() {
                        entry["oauth_providers"] = json!(identifiers);
                    }
                    if !auth_entries.is_empty() {
                        entry["oauth_provider_entries"] = json!(auth_entries);
                    }
                }
            }
            let supports_quota = caps["quota_provider"] == true;
            entry["supports_quota"] = json!(supports_quota);
            if supports_quota && adapter.is_active() {
                let identifier = quota_identifier(adapter).await;
                if !identifier.is_empty() {
                    entry["quota_provider"] = json!(identifier);
                }
            }
            entry["menus"] = Value::Array(
                plugin
                    .management
                    .as_ref()
                    .map(|registration| registration.menus())
                    .unwrap_or_default(),
            );
        }
        let enabled = config.value["plugins"]["enabled"] == true;
        for entry in entries.values_mut() {
            entry["effective_enabled"] =
                json!(enabled && entry["enabled"] == true && entry["registered"] == true);
        }
        let mut result = json!({"plugins_enabled":enabled,"plugins_dir":root,"plugins":entries.into_values().collect::<Vec<_>>()});
        plugin_store::sanitize(&mut result);
        json_response(200, result)
    }
    async fn prune_cache(&self, instances: &BTreeSet<usize>) {
        self.native
            .lock()
            .await
            .retain(|instance, _| instances.contains(instance));
    }
    async fn delete_plugin(&self, id: &str) -> Response<Body> {
        let config = match self.saved_config() {
            Ok(config) => config,
            Err(response) => return response,
        };
        let configured = config.value["plugins"]["configs"].get(id).is_some();
        if let Err(failure) = plugin_store::directory(&config.value) {
            return error(500, "plugin_directory_invalid", failure.to_string());
        }
        let path = match plugin_store::plugin_path(&config.value, id) {
            Ok(path) => path,
            Err(failure) => return error(500, "plugin_discovery_failed", failure.to_string()),
        };
        if path.is_none() && !configured {
            return error(404, "plugin_not_found", "plugin not found");
        }
        if self.application.management_plugin_busy(id).await
            && !self.application.management_unload_plugin(id).await
            && self.application.management_plugin_busy(id).await
        {
            return json_response(
                409,
                json!({"error":"plugin_delete_requires_restart","message":"loaded plugin cannot be deleted while the server is running","restart_required":true}),
            );
        }
        let deleted = if let Some(path) = &path {
            match std::fs::remove_file(path) {
                Ok(()) => true,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                Err(failure) => return error(500, "plugin_delete_failed", failure.to_string()),
            }
        } else {
            false
        };
        let changed = if configured {
            self.application
                .management_save_plugin_config(id, None, false)
                .await
        } else {
            let application = self.application.clone();
            self.application.tasks.spawn(async move {
                if let Err(error) = application.reload().await {
                    tracing::warn!(%error, "plugins could not be reloaded after deletion");
                }
                Ok(())
            });
            Ok(())
        };
        if let Err(failure) = changed {
            return json_response(
                500,
                json!({"error":"config_save_failed","message":format!("plugin deleted but saving config failed: {failure}"),"file_deleted":deleted,"path":path.as_ref().map(|path|plugin_store::path_text(path)).unwrap_or_default()}),
            );
        }
        json_sanitized(
            200,
            json!({"status":"deleted","id":id,"path":path.as_ref().map(|path|plugin_store::path_text(path)).unwrap_or_default(),"file_deleted":deleted,"configured_removed":configured,"restart_required":false}),
        )
    }
    async fn list_store(&self, refresh: &str) -> Response<Body> {
        let config = match self.saved_config() {
            Ok(config) => config,
            Err(response) => return response,
        };
        let root = match plugin_store::directory(&config.value) {
            Ok(root) => root,
            Err(failure) => return error(500, "plugin_directory_invalid", failure.to_string()),
        };
        let sources = match self.store.sources(&config.value) {
            Ok(sources) => sources,
            Err(failure) => {
                return error(500, "plugin_store_source_invalid", failure.to_string());
            }
        };
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let (plugins, errors) = self
            .store
            .catalog(
                &config.value,
                &self.application.transport,
                &sources,
                &cancel,
            )
            .await;
        if plugins.is_empty() && !errors.is_empty() {
            return error(502, "plugin_store_registry_failed", &errors[0].message);
        }
        let files = match plugin_store::discover(&config.value) {
            Ok(files) => files,
            Err(failure) => return error(500, "plugin_discovery_failed", failure.to_string()),
        };
        let registered = self.application.management_plugins().await;
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        for item in &plugins {
            *counts.entry(text(&item.plugin, "id")).or_default() += 1;
        }
        let refresh = refresh.trim().eq_ignore_ascii_case("true") || refresh.trim() == "1";
        let resolved = futures_util::future::join_all(plugins.iter().map(async |item| {
            let plugin = &item.plugin;
            let id = text(plugin, "id");
            let config_item = &config.value["plugins"]["configs"][id];
            let runtime = registered
                .iter()
                .find(|plugin| plugin.adapter.native.id() == id);
            let file = files.get(id);
            let installed = file.is_some() || runtime.is_some();
            let (installed_source, status, allowed) = plugin_store::source_status(
                config_item,
                installed,
                !config_item.is_null(),
                &sources,
                text(&item.source, "id"),
                counts[id],
            );
            let latest = if installed && allowed {
                self.store
                    .latest(
                        &config.value,
                        plugin,
                        &self.application.transport,
                        refresh,
                        true,
                        &cancel,
                    )
                    .await
            } else {
                String::new()
            };
            (
                item,
                config_item,
                runtime,
                file,
                (installed_source, status, allowed),
                latest,
            )
        }))
        .await;
        let mut entries = Vec::with_capacity(resolved.len());
        for (item, config_item, runtime, file, (installed_source, status, allowed), mut latest) in
            resolved
        {
            let plugin = &item.plugin;
            let source = &item.source;
            let id = text(plugin, "id");
            let installed = file.is_some() || runtime.is_some();
            let configured = !config_item.is_null();
            let installed_version = if let Some(runtime) = runtime {
                meta_text(&runtime.adapter.registration.metadata, "Version", "version").trim()
            } else {
                file.map_or("", |(version, _)| version.as_str())
            };
            let enabled = if configured {
                config_item["enabled"] == true
            } else {
                file.is_some()
            };
            if latest.is_empty() {
                latest = self
                    .store
                    .latest(
                        &config.value,
                        plugin,
                        &self.application.transport,
                        false,
                        false,
                        &cancel,
                    )
                    .await;
            }
            let version = if latest.is_empty() {
                text(plugin, "version")
            } else {
                &latest
            };
            let mut entry = json!({"store_id":format!("{}/{}",text(source,"id"),id),"source_id":source["id"],"source_name":source["name"],"source_url":source["url"],"id":id,"name":text(plugin,"name"),"description":text(plugin,"description"),"author":text(plugin,"author"),"version":version,"repository":text(plugin,"repository"),"install_type":plugin_store::install_type(plugin),"auth_required":plugin["auth_required"]==true,"auth_configured":plugin_store::auth_configured(&config.value,source,plugin),"installed":installed,"installed_version":installed_version,"path":file.map(|(_,path)|plugin_store::path_text(path)).unwrap_or_default(),"configured":configured,"registered":runtime.is_some(),"enabled":enabled,"effective_enabled":config.value["plugins"]["enabled"]==true&&enabled&&runtime.is_some(),"update_available":allowed&&plugin_store::update_available(installed_version,version)});
            if !installed_source.is_empty() {
                entry["installed_source_id"] = json!(installed_source);
            }
            if !status.is_empty() {
                entry["install_source_status"] = json!(status);
            }
            for key in ["logo", "homepage", "license", "tags"] {
                if plugin.get(key).is_some_and(nonempty) {
                    entry[key] = plugin[key].clone();
                }
            }
            if let Some(locales) = plugin["locales"]
                .as_object()
                .filter(|locales| !locales.is_empty())
            {
                entry["locales"] = Value::Object(
                    locales
                        .iter()
                        .map(|(key, value)| (plugin_store::escape_html(key), value.clone()))
                        .collect(),
                );
            }
            let mut platforms = Vec::new();
            if plugin_store::install_type(plugin) == "direct" {
                for artifact in plugin["install"]["artifacts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .chain(
                        plugin["versions"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .flat_map(|version| {
                                version["install"]["artifacts"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                            }),
                    )
                {
                    let platform = (text(artifact, "goos"), text(artifact, "goarch"));
                    if !platform.0.is_empty()
                        && !platform.1.is_empty()
                        && !platforms.contains(&platform)
                    {
                        platforms.push(platform);
                    }
                }
            }
            if !platforms.is_empty() {
                entry["platforms"] = json!(
                    platforms
                        .into_iter()
                        .map(|(os, arch)| json!({"goos":os,"goarch":arch}))
                        .collect::<Vec<_>>()
                );
            }
            entries.push(entry);
        }
        let mut result = json!({"plugins_enabled":config.value["plugins"]["enabled"]==true,"plugins_dir":root,"sources":sources,"plugins":entries});
        if !errors.is_empty() {
            result["source_errors"] = json!(errors);
        }
        json_sanitized(200, result)
    }
    async fn install_plugin(&self, id: &str, request: Request<Body>) -> Response<Body> {
        let requested_source = query(request.uri().query(), "source");
        let mut requested = query(request.uri().query(), "version");
        let bytes = match to_bytes(request.into_body(), usize::MAX).await {
            Ok(bytes) => bytes,
            Err(failure) => {
                return error(
                    400,
                    "invalid_request",
                    format!("read install request: {failure}"),
                );
            }
        };
        if !bytes.iter().all(u8::is_ascii_whitespace) {
            let body: Value = match serde_json::from_slice(&bytes) {
                Ok(body) => body,
                Err(failure) => {
                    return error(
                        400,
                        "invalid_request",
                        format!("decode install request: {failure}"),
                    );
                }
            };
            if !body.is_object() && !body.is_null() {
                return error(
                    400,
                    "invalid_request",
                    "decode install request: expected object",
                );
            }
            if body
                .get("version")
                .is_some_and(|value| !value.is_null() && !value.is_string())
            {
                return error(
                    400,
                    "invalid_request",
                    "decode install request: version must be a string",
                );
            }
            let version = text(&body, "version");
            if requested.is_empty() {
                requested = version.into();
            } else if !version.is_empty()
                && plugin_store::normalized_version(&requested)
                    != plugin_store::normalized_version(version)
            {
                return error(
                    400,
                    "invalid_request",
                    format!(
                        "version query {requested:?} does not match request body version {version:?}"
                    ),
                );
            }
        }
        let config = match self.saved_config() {
            Ok(config) => config,
            Err(response) => return response,
        };
        let sources = match self.store.sources(&config.value) {
            Ok(sources) => sources,
            Err(failure) => {
                return error(500, "plugin_store_source_invalid", failure.to_string());
            }
        };
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let selected: Vec<_> = if requested_source.is_empty() {
            sources.clone()
        } else {
            sources
                .iter()
                .filter(|source| text(source, "id") == requested_source)
                .cloned()
                .collect()
        };
        if selected.is_empty() {
            return error(
                404,
                "plugin_store_source_not_found",
                "plugin store source not found",
            );
        }
        let (plugins, errors) = self
            .store
            .catalog(
                &config.value,
                &self.application.transport,
                &selected,
                &cancel,
            )
            .await;
        let matches: Vec<_> = plugins
            .iter()
            .filter(|item| text(&item.plugin, "id") == id)
            .collect();
        if matches.is_empty() {
            if plugins.is_empty() && !errors.is_empty() {
                return store_error("plugin_store_registry_failed", &errors[0].cause);
            }
            return error(
                404,
                "plugin_not_found",
                if requested_source.is_empty() {
                    "plugin not found in registry"
                } else {
                    "plugin not found in registry source"
                },
            );
        }
        if matches.len() > 1 {
            return json_sanitized(
                409,
                json!({"error":"plugin_store_source_required","message":"multiple plugin store sources contain this plugin id; specify source","sources":matches.iter().map(|item|item.source.clone()).collect::<Vec<_>>()}),
            );
        }
        let selected = matches[0];
        let config_item = &config.value["plugins"]["configs"][id];
        if config_item.get("store").is_some() {
            match plugin_store::installed_source(&config_item["store"], &sources) {
                None => {
                    return json_response(
                        409,
                        json!({"error":"plugin_store_installed_source_unknown","message":"installed plugin source cannot be verified; uninstall it before reinstalling from the store","requested_source_id":selected.source["id"]}),
                    );
                }
                Some(source) if source != text(&selected.source, "id") => {
                    return json_response(
                        409,
                        json!({"error":"plugin_store_source_conflict","message":"installed plugin belongs to a different store source; uninstall it before switching sources","installed_source_id":source,"requested_source_id":selected.source["id"]}),
                    );
                }
                _ => {}
            }
        }
        let (manifest, path) = match self
            .store
            .install(
                &config.value,
                &selected.source,
                &selected.plugin,
                &requested,
                &self.application.transport,
                || self.application.management_plugin_busy(id),
                &cancel,
            )
            .await
        {
            Ok(result) => result,
            Err(RuntimeError::PluginStoreManifestInvalid(message)) => {
                return error(502, "plugin_manifest_invalid", message);
            }
            Err(failure) => return store_error("plugin_install_failed", &failure),
        };
        let patch = json!({"enabled":true,"store":plugin_store::yaml_manifest(&manifest)});
        if let Err(failure) = self
            .application
            .management_save_plugin_config(id, Some(&patch), true)
            .await
        {
            return json_response(
                500,
                json!({"error":"config_save_failed","message":format!("plugin file installed at {} but saving config failed: {failure}",path.display()),"path":path}),
            );
        }
        json_sanitized(
            200,
            json!({"status":"installed","source_id":selected.source["id"],"source_name":selected.source["name"],"source_url":selected.source["url"],"id":id,"version":manifest["version"],"install_type":plugin_store::install_type(&manifest),"path":path,"plugins_enabled":config.value["plugins"]["enabled"]==true,"restart_required":false}),
        )
    }
    async fn quota_providers(&self) -> Response<Body> {
        let mut providers = Vec::new();
        for plugin in self.application.management_plugins().await {
            let adapter = &plugin.adapter;
            if adapter.registration.capabilities["quota_provider"] != true || !adapter.is_active() {
                continue;
            }
            let identifier = quota_identifier(adapter).await;
            let identifier = if identifier.is_empty() {
                adapter.native.id().trim().to_lowercase()
            } else {
                identifier
            };
            let description = invoke(
                adapter,
                "quota.describe",
                json!({"plugin":adapter.registration.metadata}),
            )
            .await
            .unwrap_or(Value::Null);
            let mut supported = description["supported_providers"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            if supported.is_empty() && !identifier.is_empty() {
                supported.push(json!(identifier));
            }
            let display = if text(&description, "display_name").is_empty() {
                let name = meta_text(&adapter.registration.metadata, "Name", "name");
                if name.is_empty() {
                    identifier.as_str()
                } else {
                    name
                }
            } else {
                text(&description, "display_name")
            };
            let mut provider = json!({"plugin_id":adapter.native.id(),"provider":identifier,"supports_reset":description["supports_reset"]==true});
            if !supported.is_empty() {
                provider["supported_providers"] = json!(supported);
            }
            if !display.is_empty() {
                provider["display_name"] = json!(display);
            }
            providers.push(provider);
        }
        json_response(200, json!({"providers":providers}))
    }
    async fn quota_adapter(&self, plugin_id: &str, provider: &str) -> Option<Arc<PluginAdapter>> {
        let plugins = self.application.management_plugins().await;
        if !plugin_id.is_empty() {
            return plugins
                .into_iter()
                .map(|plugin| plugin.adapter)
                .find(|plugin| {
                    plugin.native.id() == plugin_id
                        && plugin.registration.capabilities["quota_provider"] == true
                        && plugin.is_active()
                });
        }
        let provider = provider.trim().to_lowercase();
        if provider.is_empty() {
            return None;
        }
        for plugin in &plugins {
            let plugin = &plugin.adapter;
            if plugin.registration.capabilities["quota_provider"] != true || !plugin.is_active() {
                continue;
            }
            if quota_identifier(plugin).await == provider
                || plugin.native.id().trim().to_lowercase() == provider
            {
                return Some(plugin.clone());
            }
            if plugin.registration.capabilities["auth_provider"] == true {
                if let Ok(info) = invoke(plugin, "auth.identifier", json!({})).await {
                    if auth_identifiers(&info).0.contains(&provider) {
                        return Some(plugin.clone());
                    }
                }
            }
        }
        let active = plugins
            .iter()
            .map(|plugin| plugin.adapter.native.instance_id())
            .collect();
        self.prune_cache(&active).await;
        for plugin in plugins {
            let plugin = plugin.adapter;
            if plugin.registration.capabilities["quota_provider"] != true || !plugin.is_active() {
                continue;
            }
            let mut cache = self.native.lock().await;
            let entry = cache.entry(plugin.native.instance_id()).or_default();
            entry.refresh(&plugin);
            if entry.supported.is_none() {
                if let Ok(description) = invoke(
                    &plugin,
                    "quota.describe",
                    json!({"plugin":plugin.registration.metadata}),
                )
                .await
                {
                    entry.supported = Some(
                        description["supported_providers"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(Value::as_str)
                            .map(|provider| provider.trim().to_lowercase())
                            .collect(),
                    );
                }
            }
            if entry
                .supported
                .as_ref()
                .is_some_and(|supported| supported.iter().any(|id| id == &provider))
                && plugin.is_active()
            {
                return Some(plugin);
            }
        }
        None
    }
    async fn credential_quota(
        &self,
        operation: LegacyOperation,
        request: Request<Body>,
        path_plugin: Option<&str>,
    ) -> Response<Body> {
        use LegacyOperation::*;
        let query_index = if matches!(operation, GetPluginQuota | ResetPluginQuota) {
            let index = query(request.uri().query(), "auth_index");
            if index.is_empty() {
                query(request.uri().query(), "authIndex")
            } else {
                index
            }
        } else {
            String::new()
        };
        let body = if operation == GetPluginQuota || !query_index.is_empty() {
            json!({"auth_index":query_index})
        } else {
            match json_body(request).await {
                Ok(body) => body,
                Err(response) if response.status() == StatusCode::PAYLOAD_TOO_LARGE => {
                    return json_response(413, json!({"error":"invalid request body"}));
                }
                Err(_) if operation == ResetPluginQuota => Value::Null,
                Err(_) => return json_response(400, json!({"error":"invalid request body"})),
            }
        };
        if !body.is_object() && !body.is_null() {
            return json_response(400, json!({"error":"invalid request body"}));
        }
        if [
            "auth_index",
            "authIndex",
            "AuthIndex",
            "plugin_id",
            "provider",
        ]
        .iter()
        .any(|key| {
            body.get(key)
                .is_some_and(|value| !value.is_null() && !value.is_string())
        }) {
            return json_response(400, json!({"error":"invalid request body"}));
        }
        let index = ["auth_index", "authIndex", "AuthIndex"]
            .iter()
            .map(|key| text(&body, key))
            .find(|value| !value.is_empty())
            .unwrap_or("");
        if index.is_empty() {
            return json_response(400, json!({"error":"auth_index is required"}));
        }
        let Some(auth) = self
            .application
            .scheduler
            .credentials()
            .into_iter()
            .find(|auth| auth.auth_index.as_ref() == index)
        else {
            return json_response(404, json!({"error":"auth not found"}));
        };
        let plugin_id = path_plugin.unwrap_or_else(|| text(&body, "plugin_id"));
        let provider = if path_plugin.is_some() || text(&body, "provider").is_empty() {
            auth.provider.as_ref()
        } else {
            text(&body, "provider")
        };
        let reset = matches!(operation, ResetPluginQuota | ResetCredentialQuota);
        let Some(adapter) = self.quota_adapter(plugin_id, provider).await else {
            if path_plugin.is_some() || (reset && !plugin_id.is_empty()) {
                return json_response(404, json!({"error":"quota provider not found for plugin"}));
            }
            if !reset {
                return self.quota_probe(&auth).await;
            }
            return json_response(
                501,
                json!({"error":"no quota provider available for credential to reset"}),
            );
        };
        let storage = self
            .application
            .credentials
            .as_ref()
            .filter(|_| !auth.file_name.is_empty())
            .and_then(|credentials| {
                std::fs::read(credentials.directory().join(auth.file_name.as_ref())).ok()
            });
        let mut request = json!({"auth_index":auth.auth_index,"auth_id":auth.id,"provider":provider,"metadata":auth.metadata,"attributes":auth.attributes,"host":self.application.management_plugin_host()});
        if let Some(storage) = storage {
            request["storage_json"] = json!(STANDARD.encode(storage));
        }
        let response = match adapter
            .invoke_with_proxy(
                CancellationToken::new(),
                if reset { "quota.reset" } else { "quota.fetch" },
                request,
                &auth.proxy_url,
            )
            .await
        {
            Ok(response) => response,
            Err(failure) => {
                adapter.report_failure(&failure);
                return json_response(
                    502,
                    json!({"error":format!("{}: {failure}",if reset && path_plugin.is_some(){"failed to reset quota"}else if reset{"plugin quota reset failed"}else{"failed to fetch quota"})}),
                );
            }
        };
        if reset {
            if response["success"] != true {
                return json_response(
                    502,
                    json!({"error":if text(&response,"message").is_empty(){if path_plugin.is_some(){"quota reset rejected by plugin"}else{"quota reset rejected by provider"}}else{text(&response,"message")}}),
                );
            }
            if let Err(failure) = self.application.management_reset_quota(&auth.id).await {
                return json_response(
                    500,
                    json!({"error":format!("failed to reset routing quota: {failure}")}),
                );
            }
            let mut result = json!({"status":"ok","auth_index":auth.auth_index});
            if !text(&response, "message").is_empty() {
                result["message"] = response["message"].clone();
            }
            json_response(200, result)
        } else {
            match serde_json::from_value::<QuotaResponse>(response) {
                Ok(response) => json_response(200, serde_json::to_value(response).unwrap()),
                Err(failure) => json_response(
                    502,
                    json!({"error":format!("failed to fetch quota: {failure}")}),
                ),
            }
        }
    }
    async fn quota_probe(&self, auth: &Arc<CredentialSnapshot>) -> Response<Body> {
        quota_probe(&self.application, auth).await
    }
}

fn nonempty(value: &Value) -> bool {
    !value.is_null()
        && value.as_str() != Some("")
        && value.as_array().is_none_or(|items| !items.is_empty())
        && value.as_object().is_none_or(|items| !items.is_empty())
}
fn empty_entry(id: &str) -> Value {
    json!({"id":id,"path":"","configured":false,"registered":false,"enabled":false,"effective_enabled":false,"supports_oauth":false,"oauth_provider":"","supports_quota":false,"logo":"","config_fields":[],"menus":[],"metadata":null})
}
fn meta_text<'a>(value: &'a Value, pascal: &str, snake: &str) -> &'a str {
    value
        .get(pascal)
        .or_else(|| value.get(snake))
        .and_then(Value::as_str)
        .unwrap_or("")
}
fn config_fields(metadata: &Value) -> Vec<Value> {
    metadata.get("ConfigFields").or_else(||metadata.get("config_fields")).and_then(Value::as_array).into_iter().flatten().map(|field|json!({"default":field.get("Default").or_else(||field.get("default")).cloned().unwrap_or(Value::Null),"name":meta_text(field,"Name","name"),"type":meta_text(field,"Type","type"),"enum_values":field.get("EnumValues").or_else(||field.get("enum_values")).cloned().unwrap_or(json!([])),"description":meta_text(field,"Description","description")})).collect()
}
fn auth_identifiers(info: &Value) -> (Vec<String>, Vec<Value>) {
    let mut ids = Vec::new();
    for value in std::iter::once(text(info, "identifier"))
        .chain(
            info["identifiers"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str),
        )
        .flat_map(|value| value.split(','))
    {
        let id = value.trim().to_lowercase();
        if !id.is_empty() && !ids.contains(&id) {
            ids.push(id);
        }
    }
    let mut entries = Vec::new();
    for entry in info["entries"].as_array().into_iter().flatten() {
        for id in text(entry, "identifier").split(',') {
            let id = id.trim().to_lowercase();
            if !id.is_empty() {
                if !ids.contains(&id) {
                    ids.push(id.clone());
                }
                entries.push(
                    json!({"identifier":id,"name":text(entry,"name"),"logo":text(entry,"logo")}),
                );
            }
        }
    }
    (ids, entries)
}
async fn quota_identifier(plugin: &Arc<PluginAdapter>) -> String {
    invoke(plugin, "quota.identifier", json!({}))
        .await
        .map(|value| text(&value, "identifier").trim().to_lowercase())
        .unwrap_or_default()
}
pub(super) async fn invoke(
    plugin: &Arc<PluginAdapter>,
    method: &str,
    request: Value,
) -> Result<Value, crate::plugin::PluginError> {
    let result = plugin
        .invoke(CancellationToken::new(), method, request)
        .await;
    if let Err(error) = &result {
        plugin.report_failure(error);
    }
    result
}
async fn json_body(request: Request<Body>) -> Result<Value, Response<Body>> {
    let bytes = to_bytes(request.into_body(), usize::MAX)
        .await
        .map_err(|failure| {
            error(
                if crate::runtime::http::body_limit::is_too_large(&failure) {
                    413
                } else {
                    400
                },
                "invalid_body",
                failure.to_string(),
            )
        })?;
    let mut decoder = serde_json::Deserializer::from_slice(&bytes);
    Value::deserialize(&mut decoder)
        .map_err(|failure| error(400, "invalid_body", failure.to_string()))
}
fn query(raw: Option<&str>, key: &str) -> String {
    url::form_urlencoded::parse(raw.unwrap_or("").as_bytes())
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.trim().to_owned())
        .unwrap_or_default()
}
pub(super) fn percent_decode(value: &str) -> String {
    let mut result = Vec::with_capacity(value.len());
    let bytes = value.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Some(value) = (bytes[i + 1] as char)
                .to_digit(16)
                .zip((bytes[i + 2] as char).to_digit(16))
                .map(|(hi, lo)| (hi * 16 + lo) as u8)
            {
                result.push(value);
                i += 3;
                continue;
            }
        }
        result.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&result).into_owned()
}
fn json_response(status: u16, value: Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json; charset=utf-8")
        .body(Body::from(serde_json::to_vec(&value).unwrap()))
        .unwrap()
}
fn json_sanitized(status: u16, mut value: Value) -> Response<Body> {
    plugin_store::sanitize(&mut value);
    json_response(status, value)
}
fn error(status: u16, code: &str, message: impl Into<String>) -> Response<Body> {
    json_response(status, json!({"error":code,"message":message.into()}))
}
fn store_error(code: &str, failure: &RuntimeError) -> Response<Body> {
    if matches!(failure, RuntimeError::PluginStoreLoadedLocked(_)) {
        return json_response(
            409,
            json!({"error":"plugin_update_requires_restart","message":"loaded plugin cannot be overwritten while the server is running","restart_required":true}),
        );
    }
    let RuntimeError::PluginStoreRateLimit { retry_at } = failure else {
        return error(502, code, failure.to_string());
    };
    let delay = (*retry_at - chrono::Utc::now())
        .to_std()
        .unwrap_or_default();
    let retry = delay.as_secs() + u64::from(delay.subsec_nanos() != 0);
    let mut response = json_response(
        429,
        json!({"error":"plugin_store_rate_limited","message":failure.to_string(),"retry_after":retry,"retry_at":retry_at.to_rfc3339_opts(chrono::SecondsFormat::Secs,true)}),
    );
    response.headers_mut().insert("retry-after", retry.into());
    response
}

#[cfg(test)]
#[tokio::test]
async fn plugin_store_loaded_error_maps_to_restart_conflict() {
    let response = store_error(
        "plugin_install_failed",
        &RuntimeError::PluginStoreLoadedLocked(
            "install release by tag: 1.0: locked\nv1.0: not found".into(),
        ),
    );
    assert_eq!(response.status(), 409);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        body,
        json!({
            "error": "plugin_update_requires_restart",
            "message": "loaded plugin cannot be overwritten while the server is running",
            "restart_required": true
        })
    );
    let response = store_error(
        "plugin_install_failed",
        &RuntimeError::Invalid("loaded plugin library cannot be overwritten".into()),
    );
    assert_eq!(response.status(), 502);
}

#[derive(Default, Deserialize, Serialize)]
struct QuotaResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    subscription: Option<Subscription>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    summary: Vec<QuotaMetric>,
    #[serde(
        default,
        rename = "serverTimeOffsetMs",
        alias = "server_time_offset_ms",
        skip_serializing_if = "zero"
    )]
    server_time_offset_ms: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    groups: Vec<QuotaGroup>,
}
fn zero(value: &i64) -> bool {
    *value == 0
}
#[derive(Default, Deserialize, Serialize)]
struct Subscription {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    plan: String,
    #[serde(
        default,
        rename = "tierName",
        alias = "tier_name",
        skip_serializing_if = "String::is_empty"
    )]
    tier_name: String,
    #[serde(
        default,
        rename = "tierId",
        alias = "tier_id",
        skip_serializing_if = "String::is_empty"
    )]
    tier_id: String,
}
#[derive(Default, Deserialize, Serialize)]
struct QuotaGroup {
    #[serde(
        default,
        rename = "displayName",
        alias = "display_name",
        skip_serializing_if = "String::is_empty"
    )]
    display_name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    buckets: Vec<QuotaBucket>,
}
#[derive(Default, Deserialize, Serialize)]
struct QuotaBucket {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    window: String,
    #[serde(default, rename = "remainingFraction", alias = "remaining_fraction")]
    #[serde(serialize_with = "go_float")]
    remaining_fraction: f64,
    #[serde(
        default,
        rename = "resetTime",
        alias = "reset_time",
        skip_serializing_if = "String::is_empty"
    )]
    reset_time: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    description: String,
}
#[derive(Default, Deserialize, Serialize)]
struct QuotaMetric {
    #[serde(default)]
    key: String,
    #[serde(default)]
    label: String,
    #[serde(default)]
    #[serde(serialize_with = "go_float")]
    value: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    unit: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    format: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    currency: String,
}

async fn api_call(application: &Application, request: Request<Body>) -> Response<Body> {
    use crate::runtime::management_token;
    use bytes::Bytes;
    use http::{HeaderMap, HeaderName, HeaderValue, Method};
    let body = match json_body(request).await {
        Ok(body) => body,
        Err(_) => return json_response(400, json!({"error":"invalid body"})),
    };
    if (!body.is_object() && !body.is_null())
        || [
            "method",
            "url",
            "proxy_url",
            "data",
            "auth_index",
            "authIndex",
            "AuthIndex",
        ]
        .iter()
        .any(|key| {
            body.get(key)
                .is_some_and(|value| !value.is_string() && !value.is_null())
        })
    {
        return json_response(400, json!({"error":"invalid body"}));
    }
    let method = text(&body, "method").to_uppercase();
    if method.is_empty() {
        return json_response(400, json!({"error":"missing method"}));
    }
    let raw_url = text(&body, "url");
    if raw_url.is_empty() {
        return json_response(400, json!({"error":"missing url"}));
    }
    let url = match url::Url::parse(raw_url) {
        Ok(url) if url.host_str().is_some() => url,
        _ => return json_response(400, json!({"error":"invalid url"})),
    };
    let override_proxy = text(&body, "proxy_url");
    if !override_proxy.is_empty() && management_token::parse_proxy(override_proxy).is_none() {
        return json_response(400, json!({"error":"invalid proxy_url"}));
    }
    let index = ["auth_index", "authIndex", "AuthIndex"]
        .iter()
        .map(|key| text(&body, key))
        .find(|value| !value.is_empty())
        .unwrap_or("");
    let auth = application
        .scheduler
        .credentials()
        .into_iter()
        .find(|auth| auth.auth_index.as_ref() == index);
    if body
        .get("header")
        .is_some_and(|value| !value.is_object() && !value.is_null())
        || body["header"].as_object().is_some_and(|headers| {
            headers
                .values()
                .any(|value| !value.is_string() && !value.is_null())
        })
    {
        return json_response(400, json!({"error":"invalid body"}));
    }
    let mut headers = body["header"].as_object().cloned().unwrap_or_default();
    let mut data = body["data"].as_str().unwrap_or("").to_owned();
    let cancel = CancellationToken::new();
    if data.contains("$TOKEN$")
        || headers
            .values()
            .filter_map(Value::as_str)
            .any(|value| value.contains("$TOKEN$"))
    {
        let token = match auth.as_ref() {
            Some(auth) => {
                management_token::resolve(application, auth.clone(), override_proxy, &cancel).await
            }
            None => Ok(String::new()),
        };
        let token = match token {
            Ok(token) if !token.is_empty() => token,
            Err(_) => return json_response(400, json!({"error":"auth token refresh failed"})),
            _ => {
                return json_response(
                    400,
                    json!({"error":if !index.is_empty()&&auth.is_none(){"auth credential not found for auth_index"}else{"auth token not found"}}),
                );
            }
        };
        for value in headers.values_mut() {
            if let Some(raw) = value.as_str() {
                *value = json!(raw.replace("$TOKEN$", &token));
            }
        }
        let replacement = if serde_json::from_str::<Value>(&data).is_ok()
            && token.contains(['"', '\\', '\r', '\n', '\t'])
        {
            let encoded = serde_json::to_string(&token).unwrap();
            encoded[1..encoded.len() - 1].to_owned()
        } else {
            token
        };
        data = data.replace("$TOKEN$", &replacement);
    }
    let method = match Method::from_bytes(method.as_bytes()) {
        Ok(method) => method,
        Err(_) => return json_response(400, json!({"error":"failed to build request"})),
    };
    let mut request_headers = HeaderMap::new();
    for (key, value) in headers {
        let key = match HeaderName::from_bytes(key.as_bytes()) {
            Ok(key) => key,
            Err(_) => return json_response(502, json!({"error":"request failed"})),
        };
        let value =
            match HeaderValue::from_str(value.as_str().unwrap_or("").trim_matches(['\r', '\n'])) {
                Ok(value) => value,
                Err(_) => return json_response(502, json!({"error":"request failed"})),
            };
        request_headers.insert(key, value);
    }
    let response = match management_token::send(
        application,
        auth.as_deref(),
        override_proxy,
        method,
        url,
        request_headers,
        Bytes::from(data),
        &cancel,
    )
    .await
    {
        Ok(response) => response,
        Err(management_token::ManagementRequestError::ResponseBody(_)) => {
            return json_response(502, json!({"error":"failed to read response"}));
        }
        Err(_) => return json_response(502, json!({"error":"request failed"})),
    };
    let mut headers: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, value) in &response.headers {
        let name = name
            .as_str()
            .split('-')
            .map(|part| {
                let mut name = part.to_ascii_lowercase();
                name[..1].make_ascii_uppercase();
                name
            })
            .collect::<Vec<_>>()
            .join("-");
        headers
            .entry(name)
            .or_default()
            .push(String::from_utf8_lossy(value.as_bytes()).into_owned());
    }
    json_response(
        200,
        json!({"status_code":response.status.as_u16(),"header":headers,"body":String::from_utf8_lossy(&response.body)}),
    )
}

async fn quota_probe(application: &Application, auth: &Arc<CredentialSnapshot>) -> Response<Body> {
    use crate::runtime::management_token;
    use bytes::Bytes;
    use http::{HeaderMap, HeaderName, HeaderValue, Method};
    let Some(probe) = auth
        .metadata
        .get("quota_probe")
        .filter(|value| value.is_object())
    else {
        return json_response(
            501,
            json!({"error":"no quota provider available for credential"}),
        );
    };
    if text(probe, "url").is_empty() {
        return json_response(
            501,
            json!({"error":"no quota provider available for credential"}),
        );
    }
    let mut url = text(probe, "url").to_owned();
    let mut data = probe["data"].as_str().unwrap_or("").to_owned();
    let mut headers = probe
        .get("header")
        .filter(|value| value.is_object())
        .or_else(|| probe.get("headers").filter(|value| value.is_object()))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let cancel = CancellationToken::new();
    if url.contains("$TOKEN$")
        || data.contains("$TOKEN$")
        || headers
            .values()
            .filter_map(Value::as_str)
            .any(|value| value.contains("$TOKEN$"))
    {
        let token = match management_token::resolve(application, auth.clone(), "", &cancel).await {
            Ok(token) if !token.is_empty() => token,
            Ok(_) => {
                return json_response(
                    502,
                    json!({"error":"quota probe failed: probe authentication token not found for credential"}),
                );
            }
            Err(failure) => {
                return json_response(
                    502,
                    json!({"error":format!("quota probe failed: probe authentication failed: {failure}")}),
                );
            }
        };
        url = url.replace("$TOKEN$", &token);
        data = data.replace("$TOKEN$", &token);
        for value in headers.values_mut() {
            if let Some(raw) = value.as_str() {
                *value = json!(raw.replace("$TOKEN$", &token));
            }
        }
    }
    let method = if text(probe, "method").is_empty() {
        "GET".into()
    } else {
        text(probe, "method").to_uppercase()
    };
    let (Ok(url), Ok(method)) = (url::Url::parse(&url), Method::from_bytes(method.as_bytes()))
    else {
        return json_response(
            501,
            json!({"error":"no quota provider available for credential"}),
        );
    };
    let mut request_headers = HeaderMap::new();
    for (key, value) in headers {
        if let Some(value) = value.as_str() {
            let (Ok(key), Ok(value)) = (
                HeaderName::from_bytes(key.as_bytes()),
                HeaderValue::from_str(value),
            ) else {
                return json_response(
                    502,
                    json!({"error":"quota probe failed: probe request failed: invalid header"}),
                );
            };
            request_headers.insert(key, value);
        }
    }
    let response = match management_token::send(
        application,
        Some(auth),
        "",
        method,
        url,
        request_headers,
        Bytes::from(data),
        &cancel,
    )
    .await
    {
        Ok(response) => response,
        Err(failure) => {
            return json_response(
                502,
                json!({"error":format!(
                    "quota probe failed: {}: {failure}",
                    match &failure {
                        management_token::ManagementRequestError::ResponseBody(_) => "read probe response",
                        management_token::ManagementRequestError::Request(_) => "probe request failed",
                    }
                )}),
            );
        }
    };
    if !response.status.is_success() {
        return json_response(
            502,
            json!({"error":format!("quota probe failed: probe returned status {}: {}",response.status.as_u16(),String::from_utf8_lossy(&response.body))}),
        );
    }
    let value: Value = match serde_json::from_slice(&response.body) {
        Ok(value) => value,
        Err(_) => {
            return json_response(
                502,
                json!({"error":"quota probe failed: upstream probe response is not valid JSON"}),
            );
        }
    };
    let mut result = if let Some(mapping) = probe.get("mapping").filter(|value| value.is_object()) {
        mapped_quota(&response.body, mapping)
    } else {
        normalized_probe(value)
    };
    let offset = response
        .headers
        .get("date")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| chrono::DateTime::parse_from_rfc2822(value).ok())
        .map(|date| (date.with_timezone(&chrono::Utc) - chrono::Utc::now()).num_milliseconds())
        .unwrap_or(0);
    match result.as_mut() {
        Ok(result) => {
            if result.server_time_offset_ms == 0 {
                result.server_time_offset_ms = offset;
            }
            json_response(200, serde_json::to_value(result).unwrap())
        }
        Err(failure) => json_response(
            502,
            json!({"error":format!("quota probe failed: {}{failure}",if probe["mapping"].is_object(){"probe response mapping failed: "}else{""})}),
        ),
    }
}
fn numeric(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| {
            value
                .as_str()
                .and_then(|value| value.trim().parse::<f64>().ok())
        })
        .filter(|value| value.is_finite())
}
fn summary(value: &Value) -> Vec<QuotaMetric> {
    let raw = value
        .as_object()
        .and_then(|object| {
            object
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("summary"))
        })
        .map(|(_, value)| value);
    raw.and_then(Value::as_array).into_iter().flatten().filter_map(|value|{
        let key=value["key"].as_str()?.trim();let label=value["label"].as_str()?.trim();let number=value["value"].as_f64().filter(|value|value.is_finite())?;if key.is_empty()||label.is_empty(){return None;}
        let mut metric=QuotaMetric{key:key.into(),label:label.into(),value:number,unit:text(value,"unit").into(),..Default::default()};
        match text(value,"format"){"number"=>metric.format="number".into(),"currency"=>{let currency=text(value,"currency").to_uppercase();if "AED AFN ALL AMD ANG AOA ARS AUD AWG AZN BAM BBD BDT BGN BHD BIF BMD BND BOB BOV BRL BSD BTN BWP BYN BZD CAD CDF CHE CHF CHW CLF CLP CNY COP COU CRC CUC CUP CVE CZK DJF DKK DOP DZD EGP ERN ETB EUR FJD FKP GBP GEL GHS GIP GMD GNF GTQ GYD HKD HNL HTG HUF IDR ILS INR IQD IRR ISK JMD JOD JPY KES KGS KHR KMF KPW KRW KWD KYD KZT LAK LBP LKR LRD LSL LYD MAD MDL MGA MKD MMK MNT MOP MRU MUR MVR MWK MXN MXV MYR MZN NAD NGN NIO NOK NPR NZD OMR PAB PEN PGK PHP PKR PLN PYG QAR RON RSD RUB RWF SAR SBD SCR SDG SEK SGD SHP SLE SLL SOS SRD SSP STN SVC SYP SZL THB TJS TMT TND TOP TRY TTD TWD TZS UAH UGX USD USN UYI UYU UYW UZS VED VES VND VUV WST XAF XAG XAU XBA XBB XBC XBD XCD XDR XOF XPD XPF XPT XSU XTS XUA XXX YER ZAR ZMW ZWG ZWL".split_whitespace().any(|code|code==currency){metric.format="currency".into();metric.currency=currency;}},_=>{}}
        Some(metric)
    }).collect()
}
fn normalized_probe(mut value: Value) -> Result<QuotaResponse, String> {
    let metrics = summary(&value);
    if let Some(object) = value.as_object_mut() {
        object.retain(|key, _| !key.eq_ignore_ascii_case("summary"));
    }
    let mut groups = Vec::new();
    for mut group in value["groups"].as_array().into_iter().flatten().cloned() {
        let mut buckets = Vec::new();
        for mut bucket in group["buckets"].as_array().into_iter().flatten().cloned() {
            let fraction = bucket
                .get("remainingFraction")
                .or_else(|| bucket.get("remaining_fraction"))
                .and_then(numeric);
            if let Some(fraction) = fraction {
                let object = bucket.as_object_mut().unwrap();
                object.remove("remaining_fraction");
                object.insert("remainingFraction".into(), json!(fraction));
                buckets.push(bucket);
            }
        }
        if !buckets.is_empty() {
            group["buckets"] = json!(buckets);
            groups.push(group);
        }
    }
    value["groups"] = json!(groups);
    let mut result: QuotaResponse = serde_json::from_value(value).map_err(|_| {
        "upstream probe response does not match normalized quota shape or declared mapping"
            .to_owned()
    })?;
    result.summary = metrics;
    if result
        .subscription
        .as_ref()
        .is_some_and(|subscription| !subscription.plan.trim().is_empty())
        || !result.groups.is_empty()
        || !result.summary.is_empty()
    {
        Ok(result)
    } else {
        Err(
            "upstream probe response does not match normalized quota shape or declared mapping"
                .into(),
        )
    }
}
fn mapped_quota(bytes: &[u8], mapping: &Value) -> Result<QuotaResponse, String> {
    let raw = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
    let at = |path: &str| -> Value {
        let result = gjson::get(raw, path);
        if !result.exists() {
            Value::Null
        } else {
            serde_json::from_str(result.json()).unwrap_or(Value::Null)
        }
    };
    let display = |path: &str, literal: bool| -> String {
        let value = at(path);
        if value.is_null() {
            if literal { path.into() } else { String::new() }
        } else {
            value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string())
        }
    };
    let mut result = QuotaResponse::default();
    for (field, paths) in [
        ("plan", ["plan", "plan"]),
        ("tierName", ["tier_name", "tierName"]),
        ("tierId", ["tier_id", "tierId"]),
    ] {
        let path = mapping
            .get(paths[0])
            .and_then(Value::as_str)
            .or_else(|| mapping.get(paths[1]).and_then(Value::as_str))
            .unwrap_or("");
        if path.is_empty() {
            continue;
        }
        let value = display(path, false);
        if value.trim().is_empty() {
            continue;
        }
        let subscription = result
            .subscription
            .get_or_insert_with(Subscription::default);
        match field {
            "plan" => subscription.plan = value,
            "tierName" => subscription.tier_name = value,
            _ => subscription.tier_id = value,
        }
    }
    for group in mapping["groups"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|value| value.is_object())
    {
        let mut output = QuotaGroup {
            display_name: display(
                group
                    .get("display_name")
                    .or_else(|| group.get("displayName"))
                    .and_then(Value::as_str)
                    .unwrap_or(""),
                true,
            ),
            ..Default::default()
        };
        if !text(group, "buckets_path").is_empty() {
            for item in at(text(group, "buckets_path"))
                .as_array()
                .into_iter()
                .flatten()
            {
                let get = |field: &str, default: &str| {
                    let path = if text(group, field).is_empty() {
                        default
                    } else {
                        text(group, field)
                    };
                    let raw = item.to_string();
                    let result = gjson::get(&raw, path);
                    if result.exists() {
                        serde_json::from_str(result.json()).unwrap_or(Value::Null)
                    } else {
                        Value::Null
                    }
                };
                let fraction = numeric(&get("remaining_fraction_key", "remaining_fraction"))
                    .or_else(|| {
                        let remaining = numeric(&get("remaining_amount_key", ""))?;
                        let total = numeric(&get("total_amount_key", ""))?;
                        (total > 0.0).then_some(remaining / total)
                    });
                if let Some(remaining_fraction) = fraction {
                    let string = |value: Value| {
                        value.as_str().map(str::to_owned).unwrap_or_else(|| {
                            if value.is_null() {
                                String::new()
                            } else {
                                value.to_string()
                            }
                        })
                    };
                    output.buckets.push(QuotaBucket {
                        window: string(get("window_key", "window")),
                        remaining_fraction,
                        reset_time: string(get("reset_time_key", "reset_time")),
                        description: string(get("description_key", "description")),
                    });
                }
            }
        }
        for bucket in group["buckets"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|value| value.is_object())
        {
            let fraction = (!text(bucket, "remaining_fraction").is_empty())
                .then(|| at(text(bucket, "remaining_fraction")))
                .as_ref()
                .and_then(numeric)
                .or_else(|| {
                    let remaining = numeric(&at(text(bucket, "remaining_amount")))?;
                    let total = numeric(&at(text(bucket, "total_amount")))?;
                    (total > 0.0).then_some(remaining / total)
                });
            if let Some(remaining_fraction) = fraction {
                output.buckets.push(QuotaBucket {
                    window: display(text(bucket, "window"), true),
                    remaining_fraction,
                    reset_time: display(text(bucket, "reset_time"), true),
                    description: display(text(bucket, "description"), true),
                });
            }
        }
        if !output.buckets.is_empty() {
            result.groups.push(output);
        }
    }
    let value: Value = serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
    result.summary = summary(&value);
    if !result.groups.is_empty()
        || result
            .subscription
            .as_ref()
            .is_some_and(|subscription| !subscription.plan.trim().is_empty())
        || !result.summary.is_empty()
    {
        Ok(result)
    } else {
        Err("response mapping did not match any valid quota fields in upstream response".into())
    }
}

fn go_float<S: serde::Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
    if value.fract() == 0.0 && *value >= i64::MIN as f64 && *value < i64::MAX as f64 {
        serializer.serialize_i64(*value as i64)
    } else {
        serializer.serialize_f64(*value)
    }
}
