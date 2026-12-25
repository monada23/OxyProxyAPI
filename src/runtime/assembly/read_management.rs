use super::Application;
use crate::{
    registry::ModelInfo,
    transport::{ConnectionPool, ProxyConfig, TransportProfile, TransportRequest},
};
use axum::body::to_bytes;
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode, Uri};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;

const CATALOG_REFRESH_INTERVAL: Duration = Duration::from_secs(3 * 60 * 60);
const MAX_CATALOG_BYTES: usize = 8 << 20;
const CATALOG_URLS: &[&str] = &[
    "https://raw.githubusercontent.com/router-for-me/models/refs/heads/main/models.json",
    "https://models.router-for.me/models.json",
];
const CODEX_CATALOG_URLS: &[&str] = &[
    "https://raw.githubusercontent.com/router-for-me/models/refs/heads/main/codex_client_models.json",
    "https://models.router-for.me/codex_client_models.json",
];
const DEVIN_CATALOG_URLS: &[&str] = &[
    "https://raw.githubusercontent.com/router-for-me/models/refs/heads/main/devin_models.json",
    "https://models.router-for.me/devin_models.json",
];

#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct CatalogSources {
    catalog: String,
    #[serde(rename = "codex-catalog")]
    codex_catalog: String,
    #[serde(rename = "devin-catalog")]
    devin_catalog: String,
}

#[derive(Clone, Debug, Default, Serialize)]
struct CatalogStatus {
    source: String,
    refreshed: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    skipped: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    changed_providers: Vec<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    error: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct CatalogRefreshResult {
    catalog: String,
    codex_catalog: String,
    devin_catalog: String,
    sources: CatalogSources,
    catalogs: BTreeMap<&'static str, CatalogStatus>,
    changed_providers: Vec<String>,
}

impl Application {
    pub(crate) async fn static_models_for_provider(
        &self,
        provider: &str,
    ) -> Option<Vec<ModelInfo>> {
        let provider = provider.trim().to_lowercase();
        if provider.is_empty() {
            return None;
        }
        let publication = self.publication.lock().await;
        publication
            .plugin_model_catalogs
            .get(&provider)
            .filter(|models| !models.is_empty())
            .map(|models| {
                let mut seen = BTreeSet::new();
                models
                    .iter()
                    .filter(|model| seen.insert(model.id.as_ref()))
                    .map(|model| (**model).clone())
                    .collect()
            })
    }

    pub(crate) fn local_model_catalogs(&self) -> bool {
        self.options.local_model
    }

    pub(crate) fn start_model_catalog_updater(self: &Arc<Self>, local_model: bool) {
        let app = Arc::downgrade(self);
        let stop = self.tasks.service_stop.clone();
        let changed = self.catalog_changed.clone();
        self.tasks.spawn_service(async move {
            let mut configured_sources = [None, None, None];
            let Some(application) = app.upgrade() else {
                return Ok(());
            };
            if let (_, Some(error)) = application
                .refresh_catalogs(
                    local_model,
                    stop.child_token(),
                    Some(&mut configured_sources),
                )
                .await
            {
                if !stop.is_cancelled() {
                    tracing::warn!(%error, "initial model catalog refresh failed");
                }
            }
            drop(application);

            let mut interval = tokio::time::interval(CATALOG_REFRESH_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = stop.cancelled() => return Ok(()),
                    _ = interval.tick() => (),
                    _ = changed.notified() => (),
                }
                let Some(application) = app.upgrade() else {
                    return Ok(());
                };
                if let (_, Some(error)) = application
                    .refresh_catalogs(
                        local_model,
                        stop.child_token(),
                        Some(&mut configured_sources),
                    )
                    .await
                {
                    tracing::warn!(%error, "model catalog refresh failed");
                }
            }
        });
    }

    pub(crate) async fn refresh_model_catalogs(
        &self,
        local_model: bool,
    ) -> (CatalogRefreshResult, Option<String>) {
        self.refresh_catalogs(local_model, CancellationToken::new(), None)
            .await
    }

    async fn refresh_catalogs(
        &self,
        local_model: bool,
        stop: CancellationToken,
        configured_sources: Option<&mut [Option<CancellationToken>; 3]>,
    ) -> (CatalogRefreshResult, Option<String>) {
        let _refresh = self.catalog_refresh.lock().await;
        let (sources, source_stops) = {
            let state = self.publication.lock().await;
            let sources = CatalogSources {
                catalog: state.catalog_sources["catalog"].0.clone(),
                codex_catalog: state.catalog_sources["codex-catalog"].0.clone(),
                devin_catalog: state.catalog_sources["devin-catalog"].0.clone(),
            };
            let stops = ["catalog", "codex-catalog", "devin-catalog"]
                .map(|key| state.catalog_sources[key].1.clone());
            (sources, stops)
        };
        if let Err(error) = validate_catalog_sources(&sources) {
            return (CatalogRefreshResult::default(), Some(error));
        }
        let sources = effective_catalog_sources(sources, local_model, self.home.is_some());
        let publish_embedded = match configured_sources {
            Some(previous) => std::array::from_fn(|index| {
                let changed = previous[index]
                    .as_ref()
                    .is_none_or(CancellationToken::is_cancelled);
                previous[index] = Some(source_stops[index].clone());
                changed
            }),
            None => [false; 3],
        };
        let (general, codex, devin) = tokio::join!(
            self.refresh_catalog(
                "catalog",
                &sources.catalog,
                CATALOG_URLS,
                stop.child_token(),
                source_stops[0].clone(),
                publish_embedded[0],
            ),
            self.refresh_catalog(
                "codex-catalog",
                &sources.codex_catalog,
                CODEX_CATALOG_URLS,
                stop.child_token(),
                source_stops[1].clone(),
                publish_embedded[1],
            ),
            self.refresh_catalog(
                "devin-catalog",
                &sources.devin_catalog,
                DEVIN_CATALOG_URLS,
                stop.child_token(),
                source_stops[2].clone(),
                publish_embedded[2],
            ),
        );
        let mut changed = Vec::new();
        for status in [&general.0, &codex.0, &devin.0] {
            merge_provider_names(&mut changed, &status.changed_providers);
        }
        let catalogs = BTreeMap::from([
            ("catalog", general.0),
            ("codex-catalog", codex.0),
            ("devin-catalog", devin.0),
        ]);
        let result = CatalogRefreshResult {
            catalog: catalogs["catalog"].source.clone(),
            codex_catalog: catalogs["codex-catalog"].source.clone(),
            devin_catalog: catalogs["devin-catalog"].source.clone(),
            sources: CatalogSources {
                catalog: catalogs["catalog"].source.clone(),
                codex_catalog: catalogs["codex-catalog"].source.clone(),
                devin_catalog: catalogs["devin-catalog"].source.clone(),
            },
            catalogs,
            changed_providers: changed,
        };
        let error = [general.1, codex.1, devin.1]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join("\n");
        (result, (!error.is_empty()).then_some(error))
    }

    async fn refresh_catalog(
        &self,
        key: &'static str,
        configured: &str,
        fallbacks: &[&str],
        stop: CancellationToken,
        source_stop: CancellationToken,
        publish_embedded: bool,
    ) -> (CatalogStatus, Option<String>) {
        // Source changes restore embedded catalogs; explicit refreshes only read external sources.
        if configured == "disabled" || (configured == "embed" && !publish_embedded) {
            return (
                CatalogStatus {
                    source: if configured.is_empty() {
                        fallbacks.first().copied().unwrap_or_default().to_owned()
                    } else {
                        configured.to_owned()
                    },
                    skipped: true,
                    ..Default::default()
                },
                None,
            );
        }
        let candidates = if configured.is_empty() {
            fallbacks.to_vec()
        } else {
            vec![configured]
        };
        let mut source = candidates.first().copied().unwrap_or_default().to_owned();
        for candidate in candidates {
            source = candidate.to_owned();
            let read = tokio::select! {
                _ = source_stop.cancelled() => Err("model catalog source changed during refresh".to_owned()),
                data = self.read_catalog_source(key, candidate, stop.clone()) => data,
            };
            let data = match read {
                Ok(data) => data,
                Err(_) if !stop.is_cancelled() && !source_stop.is_cancelled() => continue,
                Err(error) => {
                    return (
                        CatalogStatus {
                            source,
                            error: error.clone(),
                            ..Default::default()
                        },
                        Some(error),
                    );
                }
            };
            let mut state = self.publication.lock().await;
            if source_stop.is_cancelled() || stop.is_cancelled() {
                let error = "model catalog source changed during refresh".to_owned();
                return (
                    CatalogStatus {
                        source,
                        error: error.clone(),
                        ..Default::default()
                    },
                    Some(error),
                );
            }
            let changed_providers = match key {
                "catalog" => self.catalogs.publish_general(&data),
                "codex-catalog" => self
                    .catalogs
                    .publish_codex(&data)
                    .map(|_| Vec::new())
                    .map_err(Into::into),
                _ => self
                    .catalogs
                    .publish_devin(&data)
                    .map(|changed| {
                        if changed {
                            vec!["devin".to_owned()]
                        } else {
                            Vec::new()
                        }
                    })
                    .map_err(Into::into),
            };
            if let Ok(changed_providers) = changed_providers {
                state
                    .pending_catalog_providers
                    .extend(changed_providers.iter().cloned());
                let providers: Vec<_> = state.pending_catalog_providers.iter().cloned().collect();
                if let Err(error) = self
                    .refresh_catalog_registrations(&mut state, &providers)
                    .await
                {
                    let error = error.to_string();
                    return (
                        CatalogStatus {
                            source,
                            error: error.clone(),
                            ..Default::default()
                        },
                        Some(error),
                    );
                }
                state.pending_catalog_providers.clear();
                return (
                    CatalogStatus {
                        source,
                        refreshed: true,
                        changed_providers,
                        ..Default::default()
                    },
                    None,
                );
            }
        }
        let error = if stop.is_cancelled() {
            "model catalog refresh cancelled".to_owned()
        } else {
            "no valid model catalog source".to_owned()
        };
        (
            CatalogStatus {
                source,
                error: error.clone(),
                ..Default::default()
            },
            Some(error),
        )
    }

    async fn refresh_catalog_registrations(
        &self,
        state: &mut super::Publication,
        providers: &[String],
    ) -> crate::runtime::Result<()> {
        let config = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let mut registration_errors = Vec::new();
        for original in self.scheduler.credentials() {
            let provider = original.provider.as_ref();
            let affected = providers.iter().any(|changed| {
                changed == provider
                    || (matches!(
                        changed.as_str(),
                        "kimi" | "kimi-ai" | "kimi.ai" | "kimi.com"
                    ) && matches!(provider, "kimi" | "kimi-ai" | "kimi.ai" | "kimi.com"))
            });
            if !affected || original.disabled || original.status.as_ref() == "disabled" {
                continue;
            }
            loop {
                let Some(current) = self.scheduler.credential(&original.id) else {
                    break;
                };
                if current.disabled || current.status.as_ref() == "disabled" {
                    break;
                }
                let mut updated = (*current).clone();
                let models = match self.plugin_models(state, &mut updated, &config.value).await {
                    Ok(Some(models)) => models,
                    Ok(None) => {
                        if let Some(models) = state.plugin_executor_models.get(&updated.id) {
                            models.clone()
                        } else {
                            let mut models =
                                super::credential_models(&self.catalogs, &config.value, &updated)
                                    .to_vec();
                            if let Some(additions) =
                                state.plugin_static_models.get(updated.provider.as_ref())
                            {
                                models.extend(
                                    super::publish_credential_models(
                                        additions.to_vec(),
                                        &config.value,
                                        &updated,
                                        false,
                                    )
                                    .iter()
                                    .cloned(),
                                );
                            }
                            let mut unique = BTreeMap::new();
                            for model in models {
                                unique.entry(model.id.clone()).or_insert(model);
                            }
                            unique.into_values().collect::<Vec<_>>().into()
                        }
                    }
                    Err(error) => {
                        registration_errors.push(format!("{}: {error}", current.id));
                        break;
                    }
                };
                updated.models = models.iter().map(|model| model.id.clone()).collect();
                let updated = match self.scheduler.update_model_registration(&current, updated) {
                    Ok(updated) => updated,
                    Err(crate::scheduler::SelectionError::StaleUpdate) => continue,
                    Err(error) => return Err(super::invalid(error)),
                };
                if models.is_empty() {
                    self.registry.unregister(&updated.id);
                    state.epochs.remove(&updated.id);
                } else {
                    let epoch = self.registry.register(
                        updated.id.clone(),
                        updated.provider.clone(),
                        models,
                    );
                    state.epochs.insert(updated.id.clone(), epoch);
                }
                state.credentials.insert(updated.id.clone(), updated);
                break;
            }
        }
        self.scheduler.project_registry();
        if registration_errors.is_empty() {
            Ok(())
        } else {
            Err(super::invalid(registration_errors.join("\n")))
        }
    }

    async fn read_catalog_source(
        &self,
        key: &str,
        source: &str,
        stop: CancellationToken,
    ) -> Result<Bytes, String> {
        if source == "embed" {
            return Ok(Bytes::from_static(match key {
                "catalog" => include_bytes!("../../registry/models/models.json"),
                "codex-catalog" => include_bytes!("../../registry/models/codex_client_models.json"),
                _ => include_bytes!("../../registry/models/devin_models.json"),
            }));
        }
        if Path::new(source).is_absolute() {
            let file = tokio::select! {
                _ = stop.cancelled() => return Err("model catalog refresh cancelled".into()),
                result = tokio::fs::File::open(source) => result.map_err(|error| error.to_string())?,
            };
            let mut bytes = Vec::new();
            let mut limited = file.take((MAX_CATALOG_BYTES + 1) as u64);
            tokio::select! {
                _ = stop.cancelled() => return Err("model catalog refresh cancelled".into()),
                result = limited.read_to_end(&mut bytes) => {
                    result.map_err(|error| error.to_string())?;
                }
            }
            return if bytes.len() > MAX_CATALOG_BYTES {
                Err("catalog exceeds size limit".into())
            } else {
                Ok(Bytes::from(bytes))
            };
        }

        let uri: Uri = source
            .parse()
            .map_err(|error: http::uri::InvalidUri| error.to_string())?;
        let proxy = {
            let config = self
                .config
                .read()
                .unwrap_or_else(|error| error.into_inner());
            match config.value["proxy-url"]
                .as_str()
                .unwrap_or_default()
                .trim()
            {
                "" => ProxyConfig::Inherit,
                "direct" | "none" => ProxyConfig::Direct,
                proxy => ProxyConfig::Explicit(Arc::from(proxy)),
            }
        };
        let response = tokio::select! {
            _ = stop.cancelled() => return Err("model catalog refresh cancelled".into()),
            response = self.transport.send(TransportRequest {
                method: Method::GET,
                uri,
                headers: HeaderMap::new(),
                ordered_headers: Vec::new(),
                body: Bytes::new(),
                profile: TransportProfile::Standard,
                proxy,
                tls: None,
                pool: ConnectionPool::Shared,
                timeout: None,
            }) => response.map_err(|error| error.to_string())?,
        };
        if response.status != StatusCode::OK {
            return Err(format!("catalog HTTP status {}", response.status.as_u16()));
        }
        tokio::select! {
            _ = stop.cancelled() => Err("model catalog refresh cancelled".into()),
            bytes = to_bytes(response.body, MAX_CATALOG_BYTES) => bytes
                .map_err(|_| "catalog exceeds size limit".to_owned()),
        }
    }
}

fn validate_catalog_sources(sources: &CatalogSources) -> Result<(), String> {
    for (name, source) in [
        ("catalog", sources.catalog.as_str()),
        ("codex-catalog", sources.codex_catalog.as_str()),
        ("devin-catalog", sources.devin_catalog.as_str()),
    ] {
        if source.is_empty() || Path::new(source).is_absolute() {
            continue;
        }
        let valid = url::Url::parse(source)
            .is_ok_and(|uri| matches!(uri.scheme(), "http" | "https") && uri.host_str().is_some());
        if !valid {
            return Err(format!(
                "models.{name} must be an http(s) URL or an absolute local path"
            ));
        }
    }
    Ok(())
}

fn effective_catalog_sources(
    mut sources: CatalogSources,
    local_model: bool,
    home: bool,
) -> CatalogSources {
    if local_model {
        if sources.catalog.is_empty() {
            sources.catalog = "embed".into();
        }
        if sources.codex_catalog.is_empty() {
            sources.codex_catalog = "embed".into();
        }
        if sources.devin_catalog.is_empty() {
            sources.devin_catalog = "embed".into();
        }
    }
    if home {
        sources.catalog = "disabled".into();
        sources.devin_catalog = "disabled".into();
    }
    sources
}

fn merge_provider_names(target: &mut Vec<String>, incoming: &[String]) {
    let mut seen: BTreeSet<_> = target
        .iter()
        .map(|provider| provider.to_lowercase())
        .collect();
    for provider in incoming {
        let provider = provider.trim();
        if !provider.is_empty() && seen.insert(provider.to_lowercase()) {
            target.push(provider.to_owned());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_policy_keeps_explicit_sources_and_codex_in_home() {
        let explicit = CatalogSources {
            catalog: "http://127.0.0.1/models.json".into(),
            codex_catalog: "/tmp/codex.json".into(),
            devin_catalog: "/tmp/devin.json".into(),
        };
        validate_catalog_sources(&explicit).unwrap();
        let local = effective_catalog_sources(explicit.clone(), true, false);
        assert_eq!(local.catalog, explicit.catalog);
        assert_eq!(local.codex_catalog, explicit.codex_catalog);
        assert_eq!(local.devin_catalog, explicit.devin_catalog);
        let home = effective_catalog_sources(explicit, true, true);
        assert_eq!(home.catalog, "disabled");
        assert_eq!(home.devin_catalog, "disabled");
        assert_eq!(home.codex_catalog, "/tmp/codex.json");
        let embedded = effective_catalog_sources(CatalogSources::default(), true, false);
        assert_eq!(embedded.catalog, "embed");
        assert_eq!(embedded.codex_catalog, "embed");
        assert_eq!(embedded.devin_catalog, "embed");
        let remote = effective_catalog_sources(CatalogSources::default(), false, true);
        assert_eq!(remote.catalog, "disabled");
        assert_eq!(remote.devin_catalog, "disabled");
        assert!(remote.codex_catalog.is_empty());
    }
}
