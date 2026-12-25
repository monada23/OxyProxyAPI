pub mod catalog;

use crate::core::{CredentialId, ProviderId, ScopeSnapshot};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct ModelInfo {
    pub id: Arc<str>,
    #[serde(default)]
    pub object: Arc<str>,
    #[serde(default)]
    pub created: i64,
    #[serde(default)]
    pub owned_by: Arc<str>,
    #[serde(default, rename = "type")]
    pub kind: Arc<str>,
    #[serde(default, skip_serializing)]
    pub native_capabilities: Option<Value>,
    #[serde(default, skip_serializing)]
    pub support_configuration_update: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking: Option<ThinkingSupport>,
    #[serde(skip)]
    pub user_defined: bool,
    #[serde(flatten)]
    pub metadata: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct ThinkingSupport {
    #[serde(default, skip_serializing_if = "is_zero")]
    pub min: i64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub max: i64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub zero_allowed: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dynamic_allowed: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub disable_type: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub levels: Vec<String>,
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

#[derive(Clone, Debug)]
struct Registration {
    epoch: u64,
    provider: ProviderId,
    models: Arc<[Arc<ModelInfo>]>,
}

#[derive(Clone, Debug)]
struct Suspension {
    reason: Arc<str>,
    until: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct ClientModelProjection {
    pub suspension: Option<(&'static str, Option<Instant>)>,
    pub quota_until: Option<Instant>,
}

#[derive(Default)]
struct State {
    generation: u64,
    registrations: HashMap<CredentialId, Registration>,
    epochs: HashMap<CredentialId, u64>,
    quota: HashMap<(CredentialId, Arc<str>), Instant>,
    suspensions: HashMap<(CredentialId, Arc<str>), Suspension>,
    model_info: HashMap<Arc<str>, (Arc<ModelInfo>, usize, usize)>,
}

fn add_model_info(
    info: &mut HashMap<Arc<str>, (Arc<ModelInfo>, usize, usize)>,
    models: &[Arc<ModelInfo>],
) {
    for model in models {
        let web_search =
            usize::from(model.metadata.get("supports_web_search") == Some(&Value::Bool(true)));
        let entry = info
            .entry(model.id.clone())
            .and_modify(|entry| {
                entry.0 = model.clone();
                entry.1 += 1;
                entry.2 += web_search;
            })
            .or_insert_with(|| (model.clone(), 1, web_search));
        if entry.2 > 0 && entry.0.metadata.get("supports_web_search") != Some(&Value::Bool(true)) {
            Arc::make_mut(&mut entry.0)
                .metadata
                .insert("supports_web_search".into(), Value::Bool(true));
        }
    }
}

fn remove_model_info(
    info: &mut HashMap<Arc<str>, (Arc<ModelInfo>, usize, usize)>,
    models: &[Arc<ModelInfo>],
) {
    for model in models {
        if let std::collections::hash_map::Entry::Occupied(mut entry) = info.entry(model.id.clone())
        {
            let value = entry.get_mut();
            value.1 -= 1;
            value.2 -=
                usize::from(model.metadata.get("supports_web_search") == Some(&Value::Bool(true)));
            if value.1 == 0 {
                entry.remove();
            } else if value.2 == 0
                && value.0.metadata.get("supports_web_search") == Some(&Value::Bool(true))
            {
                Arc::make_mut(&mut value.0)
                    .metadata
                    .remove("supports_web_search");
            }
        }
    }
}

#[derive(Default)]
pub struct ModelRegistry {
    state: RwLock<State>,
}

impl ModelRegistry {
    /// Published model metadata, independent of temporary credential availability.
    pub fn lookup_model_info(&self, id: &str, provider: &str) -> Option<Arc<ModelInfo>> {
        let state = self.state.read().unwrap_or_else(|error| error.into_inner());
        state
            .registrations
            .values()
            .filter(|registration| {
                provider.is_empty() || registration.provider.eq_ignore_ascii_case(provider.trim())
            })
            .find_map(|registration| {
                registration
                    .models
                    .iter()
                    .find(|model| model.id.trim().eq_ignore_ascii_case(id.trim()))
                    .cloned()
            })
    }
    pub fn register(
        &self,
        credential: CredentialId,
        provider: ProviderId,
        models: Arc<[Arc<ModelInfo>]>,
    ) -> u64 {
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        let epoch = state.epochs.entry(credential.clone()).or_default();
        *epoch += 1;
        let epoch = *epoch;
        add_model_info(&mut state.model_info, &models);
        let previous = state.registrations.insert(
            credential,
            Registration {
                epoch,
                provider,
                models,
            },
        );
        if let Some(previous) = previous {
            remove_model_info(&mut state.model_info, &previous.models);
        }
        state.generation += 1;
        epoch
    }

    pub fn replace_fenced(
        &self,
        credential: &str,
        epoch: u64,
        models: Arc<[Arc<ModelInfo>]>,
    ) -> bool {
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        let State {
            registrations,
            model_info,
            generation,
            ..
        } = &mut *state;
        let Some(registration) = registrations
            .get_mut(credential)
            .filter(|r| r.epoch == epoch)
        else {
            return false;
        };
        add_model_info(model_info, &models);
        let previous = std::mem::replace(&mut registration.models, models);
        remove_model_info(model_info, &previous);
        *generation += 1;
        true
    }

    pub fn unregister(&self, credential: &str) {
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        if let Some(previous) = state.registrations.remove(credential) {
            remove_model_info(&mut state.model_info, &previous.models);
            state.quota.retain(|(id, _), _| id.as_ref() != credential);
            state
                .suspensions
                .retain(|(id, _), _| id.as_ref() != credential);
            state.generation += 1;
        }
    }

    pub fn set_quota_exceeded(&self, credential: CredentialId, model: Arc<str>, now: Instant) {
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        state
            .quota
            .insert((credential, model), now + Duration::from_secs(300));
        state.generation += 1;
    }

    pub fn suspend(
        &self,
        credential: CredentialId,
        model: Arc<str>,
        reason: Arc<str>,
        until: Option<Instant>,
    ) {
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        state
            .suspensions
            .insert((credential, model), Suspension { reason, until });
        state.generation += 1;
    }

    pub fn resume(&self, credential: &str, model: &str) {
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        state
            .suspensions
            .retain(|(id, m), _| id.as_ref() != credential || m.as_ref() != model);
        state
            .quota
            .retain(|(id, m), _| id.as_ref() != credential || m.as_ref() != model);
        state.generation += 1;
    }

    pub(crate) fn project_suspensions(
        &self,
        credential: &str,
        epoch: u64,
        mut projection: impl FnMut(&ModelInfo) -> ClientModelProjection,
    ) -> bool {
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        let Some((id, registration)) = state
            .registrations
            .get_key_value(credential)
            .filter(|(_, r)| r.epoch == epoch)
        else {
            return false;
        };
        let id = id.clone();
        let models = registration.models.clone();
        let mut changed = false;
        for model in models.iter() {
            let key = (id.clone(), model.id.clone());
            let projection = projection(model);
            if let Some(until) = projection.quota_until {
                if state.quota.get(&key) != Some(&until) {
                    state.quota.insert(key.clone(), until);
                    changed = true;
                }
            } else {
                changed |= state.quota.remove(&key).is_some();
            }
            match projection.suspension {
                Some((reason, until)) => {
                    if state
                        .suspensions
                        .get(&key)
                        .is_none_or(|s| s.reason.as_ref() != reason || s.until != until)
                    {
                        state.suspensions.insert(
                            key,
                            Suspension {
                                reason: Arc::from(reason),
                                until,
                            },
                        );
                        changed = true;
                    }
                }
                None => changed |= state.suspensions.remove(&key).is_some(),
            }
        }
        state.generation += u64::from(changed);
        true
    }

    pub fn generation(&self) -> u64 {
        self.state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .generation
    }

    pub fn available(&self, scope: &ScopeSnapshot, now: Instant) -> Vec<Arc<ModelInfo>> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        let scoped = scope.providers.is_some() || scope.credentials.is_some();
        let mut models: BTreeMap<Arc<str>, (Arc<ModelInfo>, usize, usize, usize)> = BTreeMap::new();
        for (id, registration) in &state.registrations {
            if scope
                .providers
                .as_ref()
                .is_some_and(|p| !p.contains(&registration.provider))
                || scope.credentials.as_ref().is_some_and(|c| !c.contains(id))
            {
                continue;
            }
            for model in registration.models.iter() {
                let entry = models.entry(model.id.clone()).or_insert_with(|| {
                    let info = if scoped {
                        model.clone()
                    } else {
                        state.model_info[&model.id].0.clone()
                    };
                    (info, 0, 0, 0)
                });
                if scoped
                    && model.metadata.get("supports_web_search") == Some(&Value::Bool(true))
                    && entry.0.metadata.get("supports_web_search") != Some(&Value::Bool(true))
                {
                    Arc::make_mut(&mut entry.0)
                        .metadata
                        .insert("supports_web_search".into(), Value::Bool(true));
                }
                let suspension = state
                    .suspensions
                    .get(&(id.clone(), model.id.clone()))
                    .filter(|s| s.until.is_none_or(|t| now < t));
                let quota = state
                    .quota
                    .get(&(id.clone(), model.id.clone()))
                    .is_some_and(|t| now < *t);
                match suspension {
                    Some(s)
                        if !s.reason.eq_ignore_ascii_case("quota")
                            && !s.reason.eq_ignore_ascii_case("credential_quota") =>
                    {
                        entry.3 += 1
                    }
                    Some(_) => entry.2 += 1,
                    None if quota => entry.2 += 1,
                    None => entry.1 += 1,
                }
            }
        }
        models
            .into_values()
            .filter_map(|(model, ready, quota, other)| {
                (ready > 0 || (quota > 0 && other == 0)).then_some(model)
            })
            .collect()
    }

    pub fn models_for_credential(&self, credential: &str) -> Option<(u64, Arc<[Arc<ModelInfo>]>)> {
        self.state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .registrations
            .get(credential)
            .map(|r| (r.epoch, r.models.clone()))
    }

    pub fn providers_for(&self, model: &str, scope: &ScopeSnapshot) -> Vec<ProviderId> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        let mut providers = Vec::new();
        for (id, registration) in &state.registrations {
            if scope
                .providers
                .as_ref()
                .is_some_and(|p| !p.contains(&registration.provider))
                || scope.credentials.as_ref().is_some_and(|c| !c.contains(id))
            {
                continue;
            }
            if registration.models.iter().any(|m| m.id.as_ref() == model)
                && !providers.contains(&registration.provider)
            {
                providers.push(registration.provider.clone());
            }
        }
        providers.sort();
        providers
    }
}

pub fn model_projection(model: &ModelInfo, format: &str) -> Value {
    let mut result = json!({"id":model.id,"object":"model","owned_by":model.owned_by});
    match format {
        "claude" => {
            result["type"] = Value::from("model");
            result["display_name"] = model
                .metadata
                .get("display_name")
                .filter(|v| v.as_str().is_some_and(|s| !s.is_empty()))
                .cloned()
                .unwrap_or_else(|| Value::from(model.id.as_ref()));
            if let Some(time) =
                chrono::DateTime::from_timestamp(model.created, 0).filter(|_| model.created > 0)
            {
                result["created_at"] =
                    Value::from(time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
            }
            for (source, target, fallback) in [
                ("context_length", "max_input_tokens", 200_000),
                ("max_completion_tokens", "max_tokens", 64_000),
            ] {
                result[target] = Value::from(
                    model
                        .metadata
                        .get(source)
                        .and_then(Value::as_i64)
                        .filter(|v| *v > 0)
                        .unwrap_or(fallback),
                );
            }
        }
        "gemini" => {
            result = json!({"name":model.metadata.get("name").and_then(Value::as_str).filter(|s| !s.is_empty()).unwrap_or(&model.id)});
            for (source, target) in [
                ("version", "version"),
                ("display_name", "displayName"),
                ("description", "description"),
                ("supportedGenerationMethods", "supportedGenerationMethods"),
                ("supported_input_modalities", "supportedInputModalities"),
                ("supported_output_modalities", "supportedOutputModalities"),
                ("supportedInputModalities", "supportedInputModalities"),
                ("supportedOutputModalities", "supportedOutputModalities"),
            ] {
                if let Some(value) = model.metadata.get(source).filter(|v| match v {
                    Value::String(s) => !s.is_empty(),
                    Value::Array(a) => !a.is_empty(),
                    _ => false,
                }) {
                    result[target] = value.clone();
                }
            }
            for (source, fallback) in [
                ("inputTokenLimit", "context_length"),
                ("outputTokenLimit", "max_completion_tokens"),
            ] {
                if let Some(value) = model
                    .metadata
                    .get(source)
                    .and_then(Value::as_i64)
                    .filter(|v| *v > 0)
                    .or_else(|| {
                        model
                            .metadata
                            .get(fallback)
                            .and_then(Value::as_i64)
                            .filter(|v| *v > 0)
                    })
                {
                    result[source] = Value::from(value);
                }
            }
        }
        "openai" => {
            if model.created > 0 {
                result["created"] = Value::from(model.created);
            }
            if !model.kind.is_empty() {
                result["type"] = Value::from(model.kind.as_ref());
            }
            for name in [
                "display_name",
                "version",
                "description",
                "context_length",
                "max_context_length",
                "max_completion_tokens",
                "supported_parameters",
            ] {
                if let Some(value) = model.metadata.get(name).filter(|v| match v {
                    Value::String(s) => !s.is_empty(),
                    Value::Array(a) => !a.is_empty(),
                    Value::Number(n) => n.as_i64().is_some_and(|i| i > 0),
                    _ => false,
                }) {
                    result[name] = value.clone();
                }
            }
        }
        _ => {
            if model.owned_by.is_empty() {
                result.as_object_mut().unwrap().remove("owned_by");
            }
            if model.created != 0 {
                result["created"] = Value::from(model.created);
            }
            if !model.kind.is_empty() {
                result["type"] = Value::from(model.kind.as_ref());
            }
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scheduler_projections_reject_superseded_registration_epochs() {
        let registry = ModelRegistry::default();
        let models = Arc::from([Arc::new(ModelInfo {
            id: "model".into(),
            ..Default::default()
        })]);
        let stale = registry.register("auth".into(), "meta".into(), models);
        let (_, models) = registry.models_for_credential("auth").unwrap();
        let current = registry.register("auth".into(), "meta".into(), models);
        let generation = registry.generation();
        assert!(
            !registry
                .project_suspensions("auth", stale, |_| panic!("stale projection was evaluated"))
        );
        assert_eq!(registry.generation(), generation);
        assert_eq!(
            registry
                .available(&ScopeSnapshot::default(), Instant::now())
                .len(),
            1
        );
        assert!(
            registry.project_suspensions("auth", current, |_| ClientModelProjection {
                suspension: Some(("unavailable", None)),
                ..Default::default()
            })
        );
        assert!(
            registry
                .available(&ScopeSnapshot::default(), Instant::now())
                .is_empty()
        );
        registry.unregister("auth");
        let generation = registry.generation();
        assert!(!registry.project_suspensions("auth", current, |_| panic!(
            "removed projection was evaluated"
        )));
        assert_eq!(registry.generation(), generation);
    }

    #[test]
    fn duplicate_model_projection_keeps_latest_registration_until_last_binding_is_removed() {
        let registry = ModelRegistry::default();
        let model = |length| {
            Arc::new(ModelInfo {
                id: "shared".into(),
                metadata: BTreeMap::from([("context_length".into(), json!(length))]),
                ..Default::default()
            })
        };
        let first = registry.register("first".into(), "provider".into(), Arc::from([model(100)]));
        registry.register("second".into(), "provider".into(), Arc::from([model(200)]));
        let scope = ScopeSnapshot::default();
        assert_eq!(
            registry.available(&scope, Instant::now())[0].metadata["context_length"],
            200
        );
        registry.unregister("second");
        assert_eq!(
            registry.available(&scope, Instant::now())[0].metadata["context_length"],
            200
        );
        assert!(registry.replace_fenced("first", first, Arc::from([model(300)])));
        assert_eq!(
            registry.available(&scope, Instant::now())[0].metadata["context_length"],
            300
        );
        registry.unregister("first");
        assert_eq!(
            registry.available(&scope, Instant::now()),
            Vec::<Arc<ModelInfo>>::new()
        );
        registry.register("first".into(), "provider".into(), Arc::from([model(400)]));
        assert_eq!(
            registry.available(&scope, Instant::now())[0].metadata["context_length"],
            400
        );
    }

    #[test]
    fn shared_models_keep_web_search_until_the_last_supporting_binding_is_removed() {
        let registry = ModelRegistry::default();
        let model = |search| {
            Arc::new(ModelInfo {
                id: "shared".into(),
                metadata: BTreeMap::from([("supports_web_search".into(), json!(search))]),
                ..Default::default()
            })
        };
        let epoch = registry.register(
            "search".into(),
            "antigravity".into(),
            Arc::from([model(true)]),
        );
        registry.register(
            "plain".into(),
            "antigravity".into(),
            Arc::from([model(false)]),
        );
        assert_eq!(
            registry.available(&ScopeSnapshot::default(), Instant::now())[0].metadata["supports_web_search"],
            true
        );
        registry.replace_fenced("search", epoch, Arc::from([model(false)]));
        assert_ne!(
            registry.available(&ScopeSnapshot::default(), Instant::now())[0]
                .metadata
                .get("supports_web_search"),
            Some(&Value::Bool(true))
        );
    }
}
