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
struct State {
    generation: u64,
    registrations: HashMap<CredentialId, Registration>,
    epochs: HashMap<CredentialId, u64>,
    quota: HashMap<(CredentialId, Arc<str>), Instant>,
    suspensions: HashMap<(CredentialId, Arc<str>), Suspension>,
}

#[derive(Default)]
pub struct ModelRegistry {
    state: RwLock<State>,
}

impl ModelRegistry {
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
        state.registrations.insert(
            credential,
            Registration {
                epoch,
                provider,
                models,
            },
        );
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
        let Some(registration) = state
            .registrations
            .get_mut(credential)
            .filter(|r| r.epoch == epoch)
        else {
            return false;
        };
        registration.models = models;
        state.generation += 1;
        true
    }

    pub fn unregister(&self, credential: &str) {
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        if state.registrations.remove(credential).is_some() {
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

    pub fn generation(&self) -> u64 {
        self.state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .generation
    }

    pub fn available(&self, scope: &ScopeSnapshot, now: Instant) -> Vec<Arc<ModelInfo>> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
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
                let entry = models
                    .entry(model.id.clone())
                    .or_insert_with(|| (model.clone(), 0, 0, 0));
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
