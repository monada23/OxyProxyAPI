use super::{Scheduler, Slot, canonical_model, cooldown::CredentialState};
use crate::{
    core::CredentialSnapshot,
    registry::{ClientModelProjection, ModelInfo},
};
use std::{sync::Arc, time::Instant};

impl Scheduler {
    /// Reconcile runtime state only after all fresh model registrations are published.
    pub fn project_registry(&self) {
        let Some(registry) = &self.registry else {
            return;
        };
        let snapshot = self.snapshot.read().unwrap();
        let now = Instant::now();
        let wall = chrono::Utc::now();
        for slot in snapshot.credentials.values() {
            let models = registry.models_for_credential(&slot.credential.id);
            slot.state.update(None, |state| {
                state.retain_models(
                    |recorded| {
                        models.as_ref().is_some_and(|(_, models)| {
                            models.iter().any(|model| {
                                state_model(&slot.credential, Some(models), &model.id)
                                    .eq_ignore_ascii_case(recorded)
                            })
                        })
                    },
                    wall,
                );
                self.project_slot(slot, state, now);
            });
        }
    }

    pub(super) fn project_slot(&self, slot: &Slot, state: &CredentialState, now: Instant) {
        let Some(registry) = &self.registry else {
            return;
        };
        let credential = &slot.credential;
        let Some((epoch, models)) = registry.models_for_credential(&credential.id) else {
            return;
        };
        registry.project_suspensions(&credential.id, epoch, |model| {
            if credential.disabled || credential.status.as_ref() == "disabled" {
                return ClientModelProjection {
                    suspension: Some(("disabled", None)),
                    ..Default::default()
                };
            }
            state.catalog_projection(state_model(credential, Some(&models), &model.id), now)
        });
    }
}

fn unprefixed<'a>(credential: &CredentialSnapshot, model: &'a str) -> &'a str {
    let model = model.trim();
    let prefix = credential.prefix.trim();
    let model = if prefix.is_empty() {
        model
    } else {
        model
            .strip_prefix(prefix)
            .and_then(|model| model.strip_prefix('/'))
            .unwrap_or(model)
    };
    canonical_model(model)
}

fn state_model<'a>(
    credential: &'a CredentialSnapshot,
    models: Option<&'a [Arc<ModelInfo>]>,
    model: &'a str,
) -> &'a str {
    let requested = model.trim();
    let prefix = credential.prefix.trim();
    let requested = if prefix.is_empty() {
        requested
    } else {
        requested
            .strip_prefix(prefix)
            .and_then(|m| m.strip_prefix('/'))
            .unwrap_or(requested)
    };
    let route = models.and_then(|models| {
        models
            .iter()
            .find(|route| route.id.trim().eq_ignore_ascii_case(model.trim()))
            .or_else(|| {
                models.iter().find(|route| {
                    canonical_model(&route.id).eq_ignore_ascii_case(canonical_model(model))
                })
            })
    });
    if matches!(credential.provider.as_ref(), "copilot" | "devin")
        && let Some(source) = route
            .and_then(|route| route.metadata.get("source_model_id"))
            .and_then(serde_json::Value::as_str)
            .filter(|source| !source.trim().is_empty())
    {
        return canonical_model(source);
    }
    // API-key execution aliases are not OAuth selection/state aliases in CPA.
    if super::auth_kind(credential) != Some(super::CandidateAuthKind::ApiKey)
        && !credential.provider.eq_ignore_ascii_case("gemini")
    {
        let per_auth = credential
            .metadata
            .get("model_aliases")
            .or_else(|| credential.metadata.get("model-aliases"))
            .or_else(|| credential.metadata.get("models"))
            .and_then(serde_json::Value::as_array)
            .filter(|entries| {
                entries.iter().any(|entry| {
                    let name = entry["name"].as_str().unwrap_or("").trim();
                    let alias = entry["alias"].as_str().unwrap_or("").trim();
                    !name.is_empty() && !alias.is_empty() && !name.eq_ignore_ascii_case(alias)
                })
            });
        if let Some(entries) = per_auth {
            for candidate in [requested, canonical_model(requested)] {
                if let Some((target, _, _)) =
                    crate::core::model_alias::oauth_alias_target(entries, candidate)
                {
                    return canonical_model(target);
                }
            }
        }
        if let Some(source) = route
            .and_then(|route| route.metadata.get("oauth_alias_source"))
            .and_then(serde_json::Value::as_str)
            .filter(|source| !source.trim().is_empty())
        {
            return canonical_model(source);
        }
    }
    unprefixed(credential, model)
}

impl Scheduler {
    pub(super) fn with_state_model<R>(
        &self,
        credential: &CredentialSnapshot,
        model: &str,
        use_key: impl FnOnce(&str) -> R,
    ) -> R {
        let models = self
            .registry
            .as_ref()
            .and_then(|registry| registry.models_for_credential(&credential.id));
        let key = state_model(
            credential,
            models.as_ref().map(|(_, models)| models.as_ref()),
            model,
        );
        use_key(key)
    }
}
