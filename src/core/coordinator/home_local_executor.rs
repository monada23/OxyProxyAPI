use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::{
    Coordinator, CredentialSnapshot, ExecutionError, ExecutionOwner, ExecutionRequest, Executor,
    HomeExecution, RequestContext, failure, thinking,
};
use crate::plugin::adapters::PluginAdapter;

const ACP_MODEL_PREFIX: &str = "acp/";

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Decision {
    kind: String,
    plugin: String,
    version: String,
    config_digest: String,
    model: String,
    principal: String,
    access_provider: String,
    error: Option<DecisionError>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct DecisionError {
    #[serde(rename = "type")]
    kind: String,
    message: String,
}

fn decode(mut value: Value) -> Result<Option<Decision>, ExecutionError> {
    // encoding/json accepts null for string fields without changing their zero values.
    if let Some(object) = value.as_object_mut() {
        for field in [
            "kind",
            "plugin",
            "version",
            "config_digest",
            "model",
            "principal",
            "access_provider",
        ] {
            if object.get(field) == Some(&Value::Null) {
                object.insert(field.into(), json!(""));
            }
        }
        if let Some(error) = object.get_mut("error").and_then(Value::as_object_mut) {
            for field in ["type", "message"] {
                if error.get(field) == Some(&Value::Null) {
                    error.insert(field.into(), json!(""));
                }
            }
        }
    }
    let decision: Decision = serde_json::from_value(value).map_err(|_| {
        failure(
            StatusCode::BAD_GATEWAY,
            "invalid_home_local_executor",
            "Home returned invalid local plugin authorization",
        )
    })?;
    if let Some(error) = &decision.error {
        if error.kind == "error" && error.message == "unsupported type" {
            return Ok(None);
        }
        let status = match error.kind.as_str() {
            "no_credentials" | "invalid_credential" => StatusCode::UNAUTHORIZED,
            "model_forbidden" => StatusCode::FORBIDDEN,
            "model_not_found" => StatusCode::NOT_FOUND,
            "user_credits_insufficient" => StatusCode::PAYMENT_REQUIRED,
            "user_period_limit_exceeded" => StatusCode::TOO_MANY_REQUESTS,
            "local_executor_unavailable" => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::BAD_GATEWAY,
        };
        return Err(failure(status, &error.kind, &error.message));
    }
    if decision.kind == "credential" {
        return Ok(None);
    }
    if decision.kind != "local-plugin"
        || decision.plugin.is_empty()
        || decision.version.is_empty()
        || decision.config_digest.is_empty()
        || decision.model.is_empty()
        || decision.principal.trim().is_empty()
    {
        return Err(failure(
            StatusCode::BAD_GATEWAY,
            "invalid_home_local_executor",
            "Home returned invalid local plugin authorization",
        ));
    }
    Ok(Some(decision))
}

/// A grant stays bound to the Home and plugin snapshots captured before authorization.
pub(crate) struct Authorization {
    coordinator: Coordinator,
    home: Arc<HomeExecution>,
    plugins: Arc<[Arc<PluginAdapter>]>,
    adapter: Arc<PluginAdapter>,
    decision: Decision,
}

impl Authorization {
    fn current(&self) -> bool {
        self.coordinator.home_required.load(std::sync::atomic::Ordering::Acquire)
            && self.home.client.heartbeat_ok()
            && self.coordinator.home.read().unwrap_or_else(|error| error.into_inner()).as_ref().is_some_and(|home| Arc::ptr_eq(home, &self.home))
            && Arc::ptr_eq(&self.plugins, &self.coordinator.plugins.read().unwrap_or_else(|error| error.into_inner()))
            && self.adapter.is_available()
            && self.plugins.iter().any(|adapter| Arc::ptr_eq(adapter, &self.adapter))
            && self.coordinator.plugin_executors.read().unwrap_or_else(|error| error.into_inner()).iter().any(|((plugin, _), executor)| {
                plugin == &self.decision.plugin && matches!(executor, Executor::Plugin { adapter, .. } if Arc::ptr_eq(adapter, &self.adapter))
            })
            && self.adapter.home_local_config_matches(&self.decision.config_digest)
    }

    pub(crate) fn validate(&self, request: &ExecutionRequest) -> Result<(), ExecutionError> {
        if !self.current() {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_executor_plugin_unavailable",
                "Local plugin executor is unavailable",
            ));
        }
        if thinking::parse_suffix(&request.model).model != self.decision.model {
            return Err(model_changed());
        }
        for body in [&request.payload, &request.original_payload] {
            if let Ok(value) = serde_json::from_slice::<Value>(body) {
                for path in ["/model", "/request/model"] {
                    if value
                        .pointer(path)
                        .and_then(Value::as_str)
                        .is_some_and(|model| !model.is_empty() && model != self.decision.model)
                    {
                        return Err(model_changed());
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn prepare(&self, request: &ExecutionRequest) -> Result<&str, ExecutionError> {
        self.validate(request)?;
        Ok(&self.decision.model)
    }
}

fn model_changed() -> ExecutionError {
    failure(
        StatusCode::BAD_REQUEST,
        "local_executor_model_changed",
        "Plugin payload changes the model authorized by Home",
    )
}

fn body_model(body: &mut Bytes, model: &str) {
    let Ok(mut value) = serde_json::from_slice::<Value>(body) else {
        return;
    };
    let mut changed = false;
    for path in ["/model", "/request/model"] {
        if let Some(value) = value.pointer_mut(path) {
            changed |= value.as_str() != Some(model);
            *value = json!(model);
        }
    }
    if changed {
        *body = Bytes::from(serde_json::to_vec(&value).expect("JSON body is serializable"));
    }
}

impl Coordinator {
    pub(super) async fn authorize_home_local_executor(
        &self,
        request: &mut ExecutionRequest,
        context: &mut RequestContext,
        home: &Arc<HomeExecution>,
        headers: Option<&BTreeMap<String, String>>,
        query: Option<&BTreeMap<String, String>>,
        cancel: &CancellationToken,
    ) -> Result<Option<(ExecutionOwner, Executor, Arc<str>)>, ExecutionError> {
        let parsed = thinking::parse_suffix(request.model.trim());
        if request.source_format.as_ref() == "openai-decisions"
            || !parsed.model.starts_with(ACP_MODEL_PREFIX)
        {
            return Ok(None);
        }
        let plugins = self
            .plugins
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let suffix = parsed.value.map(str::to_owned);
        let home_current = || {
            self.home_required
                .load(std::sync::atomic::Ordering::Acquire)
                && home.client.heartbeat_ok()
                && self
                    .home
                    .read()
                    .unwrap_or_else(|error| error.into_inner())
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, home))
        };
        if !home_current() {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_unavailable",
                "Home control center unavailable",
            ));
        }
        let _pending = home.client.pending_dispatch();
        let value = home
            .client
            .authorize_local_executor(
                parsed.model,
                headers.cloned().unwrap_or_else(|| {
                    request
                        .headers
                        .iter()
                        .filter_map(|(name, value)| {
                            value
                                .to_str()
                                .ok()
                                .map(|value| (name.to_string(), value.to_owned()))
                        })
                        .collect()
                }),
                query
                    .cloned()
                    .unwrap_or_else(|| request.query.iter().cloned().collect()),
                cancel,
            )
            .await
            .map_err(|error| {
                failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "home_unavailable",
                    &error.to_string(),
                )
            })?;
        if !home_current() {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_unavailable",
                "Home control center unavailable",
            ));
        }
        let Some(decision) = decode(value)? else {
            return Ok(None);
        };
        if parsed.model.strip_prefix(ACP_MODEL_PREFIX) != Some(decision.model.as_str()) {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid_home_local_executor",
                "Home selected a different local plugin model",
            ));
        }
        if request
            .metadata
            .get("skip_router_plugin_id")
            .and_then(Value::as_str)
            .map(str::trim)
            == Some(decision.plugin.as_str())
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "local_executor_excluded",
                "Home selected a local plugin executor excluded from this request",
            ));
        }
        let (provider, mut executor) = self
            .plugin_executors
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .find_map(|((plugin, provider), executor)| {
                (plugin == &decision.plugin).then(|| (provider.clone(), executor.clone()))
            })
            .ok_or_else(|| {
                failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "home_executor_plugin_unavailable",
                    "Local plugin executor is unavailable",
                )
            })?;
        let Executor::Plugin {
            adapter,
            local,
            authless,
            ..
        } = &mut executor
        else {
            unreachable!("plugin executor binding")
        };
        let caps = &adapter.registration.capabilities;
        let auth_provider = caps.get("auth_provider").and_then(Value::as_bool) == Some(true);
        let scope = caps
            .get("executor_model_scope")
            .and_then(Value::as_str)
            .unwrap_or(if auth_provider { "oauth" } else { "both" });
        let version = adapter
            .registration
            .metadata
            .as_object()
            .and_then(|metadata| {
                metadata
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case("version"))
            })
            .and_then(|(_, value)| value.as_str())
            .unwrap_or("");
        let protocols = ["executor_input_formats", "executor_output_formats"].map(|key| {
            caps.get(key)
                .and_then(Value::as_array)
                .is_some_and(|formats| {
                    formats.iter().any(|format| {
                        format
                            .as_str()
                            .is_some_and(|format| !format.trim().is_empty())
                    })
                })
        });
        if version != decision.version
            || scope != "static" && (auth_provider || scope != "both")
            || protocols.contains(&false)
        {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_executor_plugin_unavailable",
                "Local plugin executor is unavailable",
            ));
        }
        let authorization = Arc::new(Authorization {
            coordinator: self.clone(),
            home: home.clone(),
            plugins,
            adapter: adapter.clone(),
            decision,
        });
        if !authorization.current() {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_executor_plugin_unavailable",
                "Local plugin executor is unavailable",
            ));
        }
        let mut grant = home.producer(cancel)?;
        grant.client_identity = authorization.decision.principal.clone();
        let credential = Arc::new(CredentialSnapshot {
            provider,
            status: Arc::from("active"),
            ..Default::default()
        });
        body_model(&mut request.payload, &authorization.decision.model);
        body_model(&mut request.original_payload, &authorization.decision.model);
        request.model = Arc::from(match suffix {
            Some(suffix) => format!("{}({suffix})", authorization.decision.model),
            None => authorization.decision.model.clone(),
        });
        context.access = crate::core::AccessIdentity {
            principal: Arc::from(authorization.decision.principal.as_str()),
            provider: Arc::from(authorization.decision.access_provider.as_str()),
            is_native_key: authorization
                .decision
                .access_provider
                .eq_ignore_ascii_case("config-api-key")
                || authorization
                    .decision
                    .access_provider
                    .eq_ignore_ascii_case("config-inline"),
            ..Default::default()
        };
        *local = Some(authorization);
        *authless = true;
        Ok(Some((
            ExecutionOwner::Home {
                credential,
                grant: Arc::new(grant),
            },
            executor,
            request.model.clone(),
        )))
    }
}

#[cfg(test)]
mod tests;
