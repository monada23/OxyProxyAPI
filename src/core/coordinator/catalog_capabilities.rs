use super::{
    Coordinator, Executor, ProviderExecutor, ProviderId, ScopeSnapshot, resolve_model_alias,
};
use crate::registry::ModelInfo;
use std::sync::Arc;

impl Coordinator {
    pub(crate) fn catalog_routes(
        &self,
        model: &str,
        scope: &ScopeSnapshot,
    ) -> Vec<(ProviderId, Arc<ModelInfo>)> {
        let mut routes = Vec::new();
        let config = self.config.read().unwrap_or_else(|e| e.into_inner());
        for credential in self.scheduler.credentials() {
            if scope
                .providers
                .as_ref()
                .is_some_and(|ids| !ids.contains(&credential.provider))
                || scope
                    .credentials
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&credential.id))
            {
                continue;
            }
            if let Some((_, models)) = self.registry.models_for_credential(&credential.id) {
                for info in models.iter().filter(|info| info.id.as_ref() == model) {
                    let upstream =
                        resolve_model_alias(&config.value, &credential, model).upstream_model;
                    let info = if upstream.as_ref() != model {
                        let mut info = (**info).clone();
                        info.metadata
                            .insert("metadata_model_id".into(), serde_json::json!(upstream));
                        Arc::new(info)
                    } else {
                        info.clone()
                    };
                    routes.push((credential.provider.clone(), info));
                }
            }
        }
        routes
    }

    pub(crate) fn supports_apply_patch(&self, providers: &[ProviderId]) -> bool {
        !providers.is_empty() && providers.iter().all(|provider| {
            matches!(self.executor(provider, ""), Ok(Executor::Native(executor)) if !matches!(executor.as_ref(), ProviderExecutor::Copilot(_)))
        })
    }

    pub(crate) fn supports_native_tool_search(&self, model: &str, scope: &ScopeSnapshot) -> bool {
        let credentials = self.scheduler.credentials();
        let mut model = model;
        let mut serving = credentials
            .iter()
            .filter(|credential| {
                !credential.disabled
                    && credential.status.as_ref() != "disabled"
                    && scope
                        .providers
                        .as_ref()
                        .is_none_or(|ids| ids.contains(&credential.provider))
                    && scope
                        .credentials
                        .as_ref()
                        .is_none_or(|ids| ids.contains(&credential.id))
                    && self
                        .registry
                        .models_for_credential(&credential.id)
                        .is_some_and(|(_, models)| {
                            models.iter().any(|info| info.id.as_ref() == model)
                        })
            })
            .collect::<Vec<_>>();
        if serving.is_empty()
            && let Some((_, base)) = model.split_once('/')
        {
            model = base.trim();
            serving = credentials
                .iter()
                .filter(|credential| {
                    !credential.disabled
                        && credential.status.as_ref() != "disabled"
                        && scope
                            .providers
                            .as_ref()
                            .is_none_or(|ids| ids.contains(&credential.provider))
                        && scope
                            .credentials
                            .as_ref()
                            .is_none_or(|ids| ids.contains(&credential.id))
                        && self
                            .registry
                            .models_for_credential(&credential.id)
                            .is_some_and(|(_, models)| {
                                models.iter().any(|info| info.id.as_ref() == model)
                            })
                })
                .collect();
        }
        let config = self.config.read().unwrap_or_else(|e| e.into_inner());
        !serving.is_empty() && serving.into_iter().all(|credential| {
            matches!(self.executor(&credential.provider, ""), Ok(Executor::Native(executor)) if matches!(executor.as_ref(), ProviderExecutor::Claude(_)) && crate::providers::claude::tool_search::supported(credential, &resolve_model_alias(&config.value, credential, model).upstream_model))
        })
    }
}
