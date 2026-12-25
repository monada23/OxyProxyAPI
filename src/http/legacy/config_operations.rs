use crate::{
    config::{Config, ConfigError, ConfigSnapshot, ConfigWriteError, SCHEMA, is_v8_layout},
    runtime::{assembly::Application, credentials::synthesize_config},
};
use axum::body::{Body, to_bytes};
use http::{Request, Response, StatusCode, header};
use serde_json::{Map, Value, json};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Mutex;

pub struct ConfigOperations {
    application: Arc<Application>,
    update: Mutex<()>,
}

impl ConfigOperations {
    pub fn new(application: Arc<Application>) -> Self {
        Self {
            application,
            update: Mutex::new(()),
        }
    }

    pub async fn commit_config(
        &self,
        expected_etag: Option<&str>,
        bytes: &[u8],
    ) -> Result<ConfigSnapshot, ConfigWriteError> {
        self.application
            .management_commit_config(expected_etag, bytes)
            .await
    }

    pub async fn set_auth_disabled(
        &self,
        auth: &crate::core::CredentialSnapshot,
        disabled: bool,
    ) -> Result<bool, String> {
        if !auth
            .attributes
            .get("source")
            .is_some_and(|source| source.starts_with("config:"))
        {
            return Ok(false);
        }
        if auth.id.trim().is_empty() {
            return Err("auth id is empty".to_owned());
        }
        let family = match auth.provider.as_ref() {
            "gemini" => "gemini-api-key",
            "gemini-interactions" => "interactions-api-key",
            "claude" => "claude-api-key",
            "codex" => "codex-api-key",
            "xai" => "xai-api-key",
            "meta" => "meta-api-key",
            "vertex" => "vertex-api-key",
            _ if auth.attributes.contains_key("compat_name") => "openai-compatibility",
            _ => return Ok(false),
        };
        if self.application.current_home().is_some() || self.application.home.is_some() {
            return Err("local management disabled in Home mode".to_owned());
        }
        let _update = self.update.lock().await;
        let manager = self
            .application
            .config_manager
            .as_ref()
            .ok_or_else(|| "configuration authority unavailable".to_owned())?;
        let current = manager.snapshot().map_err(|error| error.to_string())?;
        let synthesized =
            synthesize_config(&current.config.value).map_err(|error| error.to_string())?;
        let Some(found) = synthesized
            .iter()
            .find(|candidate| candidate.id == auth.id && candidate.provider == auth.provider)
        else {
            return Ok(false);
        };
        let index = found
            .attributes
            .get("config_index")
            .and_then(|index| index.parse::<usize>().ok())
            .ok_or_else(|| "configuration credential index missing".to_owned())?;
        let mut next = current.config.value[family].clone();
        let entry = next
            .as_array_mut()
            .and_then(|entries| entries.get_mut(index))
            .ok_or_else(|| "configuration credential not found".to_owned())?;
        let entry = if family == "openai-compatibility"
            && entry["api-key-entries"]
                .as_array()
                .is_some_and(|entries| !entries.is_empty())
        {
            let position = synthesized
                .iter()
                .filter(|candidate| {
                    candidate.provider == found.provider
                        && candidate.attributes.get("config_index")
                            == found.attributes.get("config_index")
                })
                .position(|candidate| candidate.id == found.id)
                .ok_or_else(|| "configuration credential not found".to_owned())?;
            entry["api-key-entries"]
                .as_array_mut()
                .and_then(|entries| entries.get_mut(position))
                .ok_or_else(|| "configuration credential not found".to_owned())?
        } else {
            entry
        };
        let mut excluded = entry["excluded-models"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if disabled {
            if !excluded
                .iter()
                .any(|model| model.as_str().unwrap_or("").trim() == "*")
            {
                excluded.push(Value::from("*"));
            }
        } else {
            excluded.retain(|model| model.as_str().unwrap_or("").trim() != "*");
        }
        entry["excluded-models"] = Value::Array(excluded);
        let path = format!("/{family}");
        next = normalize(&path, next).map_err(|(_, error)| error)?;
        let bytes = edit_setting(&current.bytes, &current.config, &path, next)
            .map_err(|error| error.to_string())?;
        self.commit_config(Some(&current.etag), &bytes)
            .await
            .map_err(|error| error.to_string())?;
        Ok(true)
    }

    pub async fn handle(
        &self,
        operation: super::LegacyOperation,
        request: Request<Body>,
    ) -> Result<Response<Body>, Request<Body>> {
        if operation == super::LegacyOperation::GetConfig {
            // CPA serializes the accepted runtime config. The YAML and v8 routes read the file.
            let config = self
                .application
                .config_manager
                .as_ref()
                .and_then(|manager| manager.file_snapshot().ok())
                .map(|snapshot| self.application.management_config_for(&snapshot.etag))
                .unwrap_or_else(|| {
                    self.application
                        .config
                        .read()
                        .unwrap_or_else(|error| error.into_inner())
                        .clone()
                });
            return Ok(response(
                StatusCode::OK,
                project(&config.value, &SCHEMA["schema"], Projection::Json),
            ));
        }
        let Some((path, verb, _envelope)) = operation_spec(operation) else {
            return Err(request);
        };
        if self.application.current_home().is_some() || self.application.home.is_some() {
            return Ok(response(
                StatusCode::NOT_FOUND,
                json!({"error":"not found"}),
            ));
        }
        let mut query = HashMap::new();
        for (name, value) in
            url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes()).into_owned()
        {
            query.entry(name).or_insert(value);
        }
        let body = if matches!(verb, "GET" | "DELETE") {
            Value::Null
        } else {
            match to_bytes(request.into_body(), usize::MAX).await {
                Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
                    Ok(value) => value,
                    Err(_) => {
                        return Ok(response(
                            StatusCode::BAD_REQUEST,
                            json!({"error":"invalid body"}),
                        ));
                    }
                },
                Err(_) => {
                    return Ok(response(
                        StatusCode::BAD_REQUEST,
                        json!({"error":"failed to read body"}),
                    ));
                }
            }
        };
        let _update = self.update.lock().await;
        let Some(manager) = self.application.config_manager.as_ref() else {
            return Ok(response(
                StatusCode::NOT_FOUND,
                json!({"error":"not found"}),
            ));
        };
        let current = match manager.file_snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return Ok(response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"error":error.to_string()}),
                ));
            }
        };
        let config = self.application.management_config_for(&current.etag);
        if verb == "GET" {
            let raw = config.value.pointer(path).unwrap_or(&Value::Null);
            let mut value =
                if is_provider(path) || path.starts_with("/oauth-") || path == "/api-keys" {
                    project(
                        raw,
                        &SCHEMA["schema"]["fields"][path.trim_start_matches('/')],
                        Projection::Json,
                    )
                } else {
                    raw.clone()
                };
            if path == "/routing/strategy" {
                value = Value::from(
                    routing_strategy(value.as_str().unwrap_or(""))
                        .unwrap_or_else(|| value.as_str().unwrap_or("").trim()),
                );
            }
            if is_provider(path) {
                if value.is_null() {
                    value = json!([]);
                }
                self.decorate_keys(path, &config.value, &mut value);
            }
            return Ok(response(
                StatusCode::OK,
                json!({response_key(operation):value}),
            ));
        }
        if config.source_hash() != current.etag
            && let Err(error) = Config::parse_yaml(&current.bytes)
        {
            return Ok(response(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error":error.to_string()}),
            ));
        }
        let next = match mutate(operation, path, verb, &query, body, &config) {
            Ok(value) => value,
            Err((status, message)) => return Ok(response(status, json!({"error":message}))),
        };
        let setting = if next.is_boolean() || next.is_number() || next.is_string() {
            Some((config.as_ref(), path, next.clone()))
        } else {
            None
        };
        let result = match edit_setting(&current.bytes, &config, path, next) {
            Ok(bytes) => {
                self.application
                    .commit_management_update(Some(&current.etag), &bytes, setting)
                    .await
            }
            Err(error) => Err(ConfigWriteError::Invalid(error)),
        };
        match result {
            Ok(_) => {}
            Err(ConfigWriteError::PreconditionFailed | ConfigWriteError::Conflict) => {
                return Ok(response(
                    StatusCode::CONFLICT,
                    json!({"error":"configuration changed"}),
                ));
            }
            Err(error) => {
                return Ok(response(
                    StatusCode::BAD_REQUEST,
                    json!({"error":error.to_string()}),
                ));
            }
        };
        Ok(response(StatusCode::OK, json!({"status":"ok"})))
    }

    pub fn decorate_config(&self, mut value: Value) -> Value {
        let Ok(bytes) = serde_json::to_vec(&value) else {
            return value;
        };
        let Ok(config) = Config::parse_yaml(&bytes) else {
            return value;
        };
        let Ok(auths) = synthesize_config(&config.value) else {
            return value;
        };
        let live: HashMap<_, _> = self
            .application
            .scheduler
            .credentials()
            .into_iter()
            .map(|auth| (auth.id.clone(), auth.auth_index.to_string()))
            .collect();
        let Some(providers) = value.get_mut("api-keys").and_then(Value::as_object_mut) else {
            return value;
        };
        for (family, groups) in providers {
            let Some(groups) = groups.as_array_mut() else {
                continue;
            };
            let provider = if family == "interactions" {
                "gemini-interactions"
            } else {
                family.as_str()
            };
            let mut index = 0;
            for group in groups {
                if family == "openai-compatibility" {
                    if group["base-url"].as_str().unwrap_or("").trim().is_empty() {
                        continue;
                    }
                    let group_auths: Vec<_> = auths
                        .iter()
                        .filter(|auth| {
                            auth.attributes.contains_key("compat_name")
                                && auth
                                    .attributes
                                    .get("config_index")
                                    .is_some_and(|v| v == &index.to_string())
                        })
                        .collect();
                    index += 1;
                    if let Some(keys) = group["keys"].as_array_mut().filter(|v| !v.is_empty()) {
                        for (key, auth) in keys.iter_mut().zip(group_auths) {
                            key["auth_index"] = Value::from(
                                live.get(&auth.id)
                                    .cloned()
                                    .unwrap_or_else(|| auth.auth_index.to_string()),
                            );
                        }
                    } else if let Some(auth) = group_auths.first() {
                        group["auth_index"] = Value::from(
                            live.get(&auth.id)
                                .cloned()
                                .unwrap_or_else(|| auth.auth_index.to_string()),
                        );
                    }
                    continue;
                }
                let template = group.clone();
                if matches!(family.as_str(), "codex" | "xai")
                    && template["base-url"]
                        .as_str()
                        .unwrap_or("")
                        .trim()
                        .is_empty()
                {
                    continue;
                }
                let Some(keys) = group["keys"].as_array_mut() else {
                    continue;
                };
                for key in keys {
                    let auth = if matches!(family.as_str(), "gemini" | "interactions" | "vertex") {
                        let mut one_group = template.clone();
                        one_group["keys"] = json!([key.clone()]);
                        let Ok(bytes) =
                            serde_json::to_vec(&json!({"api-keys":{family.clone():[one_group]}}))
                        else {
                            continue;
                        };
                        let Ok(single) = Config::parse_yaml(&bytes) else {
                            continue;
                        };
                        let Ok(single) = synthesize_config(&single.value) else {
                            continue;
                        };
                        let Some(single) = single.first() else {
                            continue;
                        };
                        auths.iter().find(|auth| auth.id == single.id)
                    } else {
                        if family == "meta"
                            && key["api-key"].as_str().is_none_or(|key| {
                                key.trim().is_empty() || key.trim().starts_with("dca:")
                            })
                        {
                            continue;
                        }
                        let next = auths.iter().find(|auth| {
                            auth.provider.as_ref() == provider
                                && auth
                                    .attributes
                                    .get("config_index")
                                    .is_some_and(|v| v == &index.to_string())
                        });
                        index += 1;
                        next
                    };
                    if let Some(auth) = auth {
                        key["auth_index"] = Value::from(
                            live.get(&auth.id)
                                .cloned()
                                .unwrap_or_else(|| auth.auth_index.to_string()),
                        );
                    }
                }
            }
        }
        value
    }
    fn decorate_keys(&self, path: &str, config: &Value, value: &mut Value) {
        let live: HashMap<_, _> = self
            .application
            .scheduler
            .credentials()
            .into_iter()
            .map(|auth| (auth.id.clone(), auth.auth_index.to_string()))
            .collect();
        let Ok(auths) = synthesize_config(config) else {
            return;
        };
        let Some(entries) = value.as_array_mut() else {
            return;
        };
        let provider = match path {
            "/gemini-api-key" => "gemini",
            "/interactions-api-key" => "gemini-interactions",
            "/claude-api-key" => "claude",
            "/codex-api-key" => "codex",
            "/xai-api-key" => "xai",
            "/meta-api-key" => "meta",
            "/vertex-api-key" => "vertex",
            _ => "",
        };
        for auth in auths {
            if !provider.is_empty() && auth.provider.as_ref() != provider {
                continue;
            }
            if provider.is_empty() && !auth.attributes.contains_key("compat_name") {
                continue;
            }
            let Some(index) = auth
                .attributes
                .get("config_index")
                .and_then(|v| v.parse::<usize>().ok())
            else {
                continue;
            };
            let Some(entry) = entries.get_mut(index) else {
                continue;
            };
            let Some(auth_index) = live.get(&auth.id) else {
                continue;
            };
            if provider.is_empty()
                && entry["api-key-entries"]
                    .as_array()
                    .is_some_and(|v| !v.is_empty())
            {
                if let Some(key) = entry["api-key-entries"].as_array_mut().and_then(|keys| {
                    keys.iter_mut().find(|key| {
                        key["auth-index"].is_null()
                            && key["api-key"].as_str().unwrap_or("")
                                == auth
                                    .attributes
                                    .get("api_key")
                                    .map(String::as_str)
                                    .unwrap_or("")
                    })
                }) {
                    key["auth-index"] = Value::from(auth_index.clone());
                }
            } else {
                entry["auth-index"] = Value::from(auth_index.clone());
            }
        }
        if provider.is_empty() {
            for entry in entries {
                entry["disabled"] = Value::Bool(entry["disabled"].as_bool().unwrap_or(false));
                entry
                    .as_object_mut()
                    .expect("provider object")
                    .remove("connection-pool");
                if entry["models"].is_null()
                    || entry["models"].as_array().is_some_and(Vec::is_empty)
                {
                    entry
                        .as_object_mut()
                        .expect("provider object")
                        .remove("models");
                }
            }
        }
    }
}

fn operation_spec(operation: super::LegacyOperation) -> Option<(&'static str, &'static str, bool)> {
    use super::LegacyOperation::*;
    Some(match operation {
        GetDebug | PutDebug => (
            "/debug",
            if matches!(operation, GetDebug) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetLoggingToFile | PutLoggingToFile => (
            "/logging-to-file",
            if matches!(operation, GetLoggingToFile) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetLogsMaxTotalSizeMB | PutLogsMaxTotalSizeMB => (
            "/logs-max-total-size-mb",
            if matches!(operation, GetLogsMaxTotalSizeMB) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetErrorLogsMaxFiles | PutErrorLogsMaxFiles => (
            "/error-logs-max-files",
            if matches!(operation, GetErrorLogsMaxFiles) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetUsageStatisticsEnabled | PutUsageStatisticsEnabled => (
            "/usage-statistics-enabled",
            if matches!(operation, GetUsageStatisticsEnabled) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetRequestLog | PutRequestLog => (
            "/request-log",
            if matches!(operation, GetRequestLog) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetWebsocketAuth | PutWebsocketAuth => (
            "/ws-auth",
            if matches!(operation, GetWebsocketAuth) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetRequestRetry | PutRequestRetry => (
            "/request-retry",
            if matches!(operation, GetRequestRetry) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetMaxRetryCredentials | PutMaxRetryCredentials => (
            "/max-retry-credentials",
            if matches!(operation, GetMaxRetryCredentials) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetMaxRetryInterval | PutMaxRetryInterval => (
            "/max-retry-interval",
            if matches!(operation, GetMaxRetryInterval) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetForceModelPrefix | PutForceModelPrefix => (
            "/force-model-prefix",
            if matches!(operation, GetForceModelPrefix) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetRoutingStrategy | PutRoutingStrategy => (
            "/routing/strategy",
            if matches!(operation, GetRoutingStrategy) {
                "GET"
            } else {
                "PUT"
            },
            false,
        ),
        GetProxyURL | PutProxyURL | DeleteProxyURL => (
            "/proxy-url",
            if matches!(operation, GetProxyURL) {
                "GET"
            } else if matches!(operation, DeleteProxyURL) {
                "DELETE"
            } else {
                "PUT"
            },
            false,
        ),
        GetSwitchProject | PutSwitchProject => (
            "/quota-exceeded/switch-project",
            if matches!(operation, GetSwitchProject) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetSwitchPreviewModel | PutSwitchPreviewModel => (
            "/quota-exceeded/switch-preview-model",
            if matches!(operation, GetSwitchPreviewModel) {
                "GET"
            } else {
                "PUT"
            },
            true,
        ),
        GetAPIKeys | PutAPIKeys | PatchAPIKeys | DeleteAPIKeys => (
            "/api-keys",
            if matches!(operation, GetAPIKeys) {
                "GET"
            } else if matches!(operation, PutAPIKeys) {
                "PUT"
            } else if matches!(operation, PatchAPIKeys) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetGeminiKeys | PutGeminiKeys | PatchGeminiKey | DeleteGeminiKey => (
            "/gemini-api-key",
            if matches!(operation, GetGeminiKeys) {
                "GET"
            } else if matches!(operation, PutGeminiKeys) {
                "PUT"
            } else if matches!(operation, PatchGeminiKey) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetInteractionsKeys
        | PutInteractionsKeys
        | PatchInteractionsKey
        | DeleteInteractionsKey => (
            "/interactions-api-key",
            if matches!(operation, GetInteractionsKeys) {
                "GET"
            } else if matches!(operation, PutInteractionsKeys) {
                "PUT"
            } else if matches!(operation, PatchInteractionsKey) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetClaudeKeys | PutClaudeKeys | PatchClaudeKey | DeleteClaudeKey => (
            "/claude-api-key",
            if matches!(operation, GetClaudeKeys) {
                "GET"
            } else if matches!(operation, PutClaudeKeys) {
                "PUT"
            } else if matches!(operation, PatchClaudeKey) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetCodexKeys | PutCodexKeys | PatchCodexKey | DeleteCodexKey => (
            "/codex-api-key",
            if matches!(operation, GetCodexKeys) {
                "GET"
            } else if matches!(operation, PutCodexKeys) {
                "PUT"
            } else if matches!(operation, PatchCodexKey) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetXAIKeys | PutXAIKeys | PatchXAIKey | DeleteXAIKey => (
            "/xai-api-key",
            if matches!(operation, GetXAIKeys) {
                "GET"
            } else if matches!(operation, PutXAIKeys) {
                "PUT"
            } else if matches!(operation, PatchXAIKey) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetMetaKeys | PutMetaKeys | PatchMetaKey | DeleteMetaKey => (
            "/meta-api-key",
            if matches!(operation, GetMetaKeys) {
                "GET"
            } else if matches!(operation, PutMetaKeys) {
                "PUT"
            } else if matches!(operation, PatchMetaKey) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetOpenAICompat | PutOpenAICompat | PatchOpenAICompat | DeleteOpenAICompat => (
            "/openai-compatibility",
            if matches!(operation, GetOpenAICompat) {
                "GET"
            } else if matches!(operation, PutOpenAICompat) {
                "PUT"
            } else if matches!(operation, PatchOpenAICompat) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetVertexCompatKeys
        | PutVertexCompatKeys
        | PatchVertexCompatKey
        | DeleteVertexCompatKey => (
            "/vertex-api-key",
            if matches!(operation, GetVertexCompatKeys) {
                "GET"
            } else if matches!(operation, PutVertexCompatKeys) {
                "PUT"
            } else if matches!(operation, PatchVertexCompatKey) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetOAuthExcludedModels
        | PutOAuthExcludedModels
        | PatchOAuthExcludedModels
        | DeleteOAuthExcludedModels => (
            "/oauth-excluded-models",
            if matches!(operation, GetOAuthExcludedModels) {
                "GET"
            } else if matches!(operation, PutOAuthExcludedModels) {
                "PUT"
            } else if matches!(operation, PatchOAuthExcludedModels) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetOAuthModelAlias | PutOAuthModelAlias | PatchOAuthModelAlias | DeleteOAuthModelAlias => (
            "/oauth-model-alias",
            if matches!(operation, GetOAuthModelAlias) {
                "GET"
            } else if matches!(operation, PutOAuthModelAlias) {
                "PUT"
            } else if matches!(operation, PatchOAuthModelAlias) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        GetOAuthRequestScopedErrors
        | PutOAuthRequestScopedErrors
        | PatchOAuthRequestScopedErrors
        | DeleteOAuthRequestScopedErrors => (
            "/oauth-request-scoped-errors",
            if matches!(operation, GetOAuthRequestScopedErrors) {
                "GET"
            } else if matches!(operation, PutOAuthRequestScopedErrors) {
                "PUT"
            } else if matches!(operation, PatchOAuthRequestScopedErrors) {
                "PATCH"
            } else {
                "DELETE"
            },
            false,
        ),
        _ => return None,
    })
}

type MutationError = (StatusCode, String);

fn bad(message: &str) -> MutationError {
    (StatusCode::BAD_REQUEST, message.to_owned())
}

fn missing(message: &str) -> MutationError {
    (StatusCode::NOT_FOUND, message.to_owned())
}

fn is_provider(path: &str) -> bool {
    matches!(
        path,
        "/gemini-api-key"
            | "/interactions-api-key"
            | "/claude-api-key"
            | "/codex-api-key"
            | "/xai-api-key"
            | "/meta-api-key"
            | "/vertex-api-key"
            | "/openai-compatibility"
    )
}

fn edit_setting(
    bytes: &[u8],
    config: &Config,
    path: &str,
    mut next: Value,
) -> Result<Vec<u8>, ConfigError> {
    let raw = Config::document_value(bytes)?;
    let key = path.trim_start_matches('/');
    let grouped = is_v8_layout(&raw);
    let parts = if !grouped {
        key.split('/').map(str::to_owned).collect()
    } else if is_provider(path) {
        let family = key.trim_end_matches("-api-key");
        let previous = project(
            &config.value[key],
            &SCHEMA["schema"]["fields"][key],
            Projection::Yaml,
        );
        next = match raw["api-keys"].get(family) {
            Some(groups) if next == previous => groups.clone(),
            _ => grouped_keys(path, next),
        };
        vec!["api-keys".to_owned(), family.to_owned()]
    } else {
        let dotted = key.replace('/', ".");
        let target = SCHEMA["paths"]
            .as_array()
            .expect("paths")
            .iter()
            .find(|pair| pair[0] == dotted)
            .map_or(dotted.as_str(), |pair| pair[1].as_str().expect("path"));
        target.split('.').map(str::to_owned).collect()
    };
    let omitted_default = !is_provider(path)
        && !path.starts_with("/oauth-")
        && (next == false
            || next.as_i64() == Some(0)
            || next == ""
            || (key == "routing/strategy" && next == "round-robin"))
        && config.value.pointer(path) == Some(&next)
        && raw.pointer(path).is_none()
        && raw.pointer(&format!("/{}", parts.join("/"))).is_none();
    let edited = if omitted_default && grouped {
        Config::prepare_v8_management(&Config::project_v8_layout(bytes, &[])?)?
    } else if omitted_default {
        bytes.to_vec()
    } else if grouped {
        Config::edit_v8_management(bytes, &parts, Some(&next), false)?
    } else {
        Config::edit_management(bytes, &parts, Some(&next), false)?
    };
    config.render_legacy_save(edited, grouped)
}

fn grouped_keys(path: &str, value: Value) -> Value {
    let entries = value.as_array().cloned().unwrap_or_default();
    Value::Array(
        entries
            .into_iter()
            .enumerate()
            .map(|(index, mut entry)| {
                let fields = entry.as_object_mut().expect("credential object");
                if path == "/openai-compatibility" {
                    let keys = fields
                        .remove("api-key-entries")
                        .unwrap_or_else(|| json!([]));
                    fields.insert(
                        "keys".to_owned(),
                        if keys.is_null() { json!([]) } else { keys },
                    );
                    entry
                } else {
                    let family = path.trim_start_matches('/').trim_end_matches("-api-key");
                    let mut group = Map::new();
                    group.insert(
                        "name".to_owned(),
                        Value::from(format!("{family}-{}", index + 1)),
                    );
                    for field in [
                        "base-url",
                        "priority",
                        "prefix",
                        "proxy-url",
                        "headers",
                        "models",
                        "excluded-models",
                        "disable-cooling",
                        "request-retry",
                        "request-scoped-errors",
                        "connection-pool",
                        "allow-vertex-signatures",
                    ] {
                        if field == "allow-vertex-signatures"
                            && !matches!(family, "gemini" | "interactions")
                        {
                            continue;
                        }
                        if let Some(value) = fields.remove(field) {
                            group.insert(field.to_owned(), value);
                        }
                    }
                    group.insert("keys".to_owned(), json!([entry]));
                    Value::Object(group)
                }
            })
            .collect(),
    )
}

fn routing_strategy(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "round-robin" | "roundrobin" | "rr" => Some("round-robin"),
        "weighted-round-robin" | "weightedroundrobin" | "wrr" => Some("weighted-round-robin"),
        "fill-first" | "fillfirst" | "ff" => Some("fill-first"),
        _ => None,
    }
}

// The pinned schema describes YAML fields. Go's JSON tags control zero-value omission.
fn omit_empty(name: &str, key: &str) -> bool {
    match name {
        "Config" => matches!(
            key,
            "gpt-image-2-base-model"
                | "video-result-auth-cache-ttl"
                | "nonstream-keepalive-interval"
                | "antigravity-signature-cache-enabled"
                | "antigravity-signature-bypass-strict"
                | "oauth-excluded-models"
                | "oauth-model-alias"
                | "oauth-request-scoped-errors"
                | "oauth-settings"
        ),
        "ResponseCompressionConfig" => key == "enabled",
        "PluginsConfig" => matches!(key, "store-sources" | "store-auth" | "auth-revision"),
        "KVStoreConfig" => key != "disabled",
        "CodexConfig" => matches!(
            key,
            "websocket-compression"
                | "upstream-request-compression-min-bytes"
                | "stream-bootstrap-timeout"
                | "signin-with-chatgpt-identifier"
        ),
        "ClaudeConfig" => key == "oauth-include-create-api-key",
        "ClaudeHeaderDefaults" => matches!(
            key,
            "stabilize-device-profile"
                | "native-entrypoints"
                | "anthropic-beta-strip"
                | "anthropic-beta-append"
                | "inject-diagnostics"
                | "client-request-id"
        ),
        "PayloadReplaceTarget" => key == "paths",
        "ClaudeKey" | "CodexKey" => !matches!(key, "api-key" | "base-url" | "proxy-url" | "models"),
        "GeminiKey" | "VertexCompatKey" | "OpenAICompatibilityAPIKey" => key != "api-key",
        "OpenAICompatibility" => !matches!(key, "name" | "base-url" | "models"),
        "ClaudeModel"
        | "CodexModel"
        | "GeminiModel"
        | "VertexCompatModel"
        | "OpenAICompatibilityModel"
        | "OAuthModelAlias" => !matches!(key, "name" | "alias"),
        "OAuthModelSetting" => key != "name",
        "AntigravityConfig"
        | "AntigravityConnectionPoolConfig"
        | "AuthConfig"
        | "CatalogSources"
        | "ClaudeCloakDefaults"
        | "CloakConfig"
        | "DevinConfig"
        | "PluginInstanceConfig"
        | "ProxyConnectionPoolConfig"
        | "RequestScopedErrorRule"
        | "RoutingConfig"
        | "StreamingConfig"
        | "ThinkingSupport" => true,
        _ => false,
    }
}

fn json_name<'a>(name: &str, key: &'a str) -> &'a str {
    match (name, key) {
        ("AuthConfig", "apply-to") => "apply_to",
        ("AuthConfig", "token-env") => "token_env",
        ("AuthConfig", "username-env") => "username_env",
        ("AuthConfig", "password-env") => "password_env",
        ("AuthConfig", "header-name") => "header_name",
        ("AuthConfig", "header-value-env") => "header_value_env",
        ("AuthConfig", "allow-insecure") => "allow_insecure",
        ("ThinkingSupport", "zero-allowed") => "zero_allowed",
        ("ThinkingSupport", "dynamic-allowed") => "dynamic_allowed",
        ("ThinkingSupport", "disable-type") => "disable_type",
        _ => key,
    }
}

#[derive(Clone, Copy)]
enum Projection {
    Json,
    Yaml,
}

fn empty_value(value: &Value, field: &Value) -> bool {
    if field["pointer"] == true {
        return value.is_null();
    }
    match value {
        Value::Null => true,
        Value::Bool(v) => !v,
        Value::Number(v) => v.as_i64() == Some(0),
        Value::String(v) => v.is_empty(),
        Value::Array(v) => v.is_empty(),
        Value::Object(v) => field["kind"] == "map" && v.is_empty(),
    }
}

fn project(value: &Value, schema: &Value, output: Projection) -> Value {
    if value.is_null() {
        return Value::Null;
    }
    match schema["kind"].as_str().unwrap_or("") {
        "struct" => {
            let name = schema["name"].as_str().expect("struct name");
            if name == "PluginInstanceConfig" && !value.is_object() {
                return json!({"enabled":false});
            }
            let fields = schema["fields"].as_object().expect("struct fields");
            Value::Object(
                fields
                    .iter()
                    .filter_map(|(key, field)| {
                        if matches!(
                            (name, key.as_str()),
                            (
                                "Config",
                                "host" | "port" | "github-token" | "remote-management" | "auth-dir"
                            ) | ("CodexLiveICEServer", "username" | "credential")
                        ) {
                            return None;
                        }
                        let json_key = json_name(name, key);
                        // Plugin store auth is already normalized to JSON names at load time.
                        let child = &value[if name == "AuthConfig" { json_key } else { key }];
                        if omit_empty(name, key) && empty_value(child, field) {
                            return None;
                        }
                        let key = match output {
                            Projection::Json => json_key,
                            Projection::Yaml => key,
                        };
                        Some((key.to_owned(), project(child, field, output)))
                    })
                    .collect(),
            )
        }
        "slice" | "array" => Value::Array(
            value
                .as_array()
                .expect("typed array")
                .iter()
                .map(|v| project(v, &schema["element"], output))
                .collect(),
        ),
        "map" => Value::Object(
            value
                .as_object()
                .expect("typed map")
                .iter()
                .map(|(key, v)| (key.clone(), project(v, &schema["element"], output)))
                .collect(),
        ),
        _ => value.clone(),
    }
}

fn json_zero(schema: &Value) -> Value {
    if schema["pointer"] == true {
        return Value::Null;
    }
    match schema["kind"].as_str().unwrap_or("") {
        "struct" => Value::Object(
            schema["fields"]
                .as_object()
                .expect("fields")
                .iter()
                .map(|(key, field)| (key.clone(), json_zero(field)))
                .collect(),
        ),
        "string" => Value::from(""),
        "bool" => Value::Bool(false),
        "int" | "int64" => Value::from(0),
        _ => Value::Null,
    }
}

// JSON management input must not inherit YAML's scalar coercions.
fn decode_json(value: &Value, schema: &Value) -> Result<Value, MutationError> {
    if value.is_null() {
        return Ok(json_zero(schema));
    }
    Ok(match schema["kind"].as_str().unwrap_or("") {
        "struct" => {
            let input = value.as_object().ok_or_else(|| bad("invalid body"))?;
            let mut fields = Map::new();
            let name = schema["name"].as_str().expect("struct name");
            for (key, field) in schema["fields"].as_object().expect("fields") {
                let json_key = json_name(name, key);
                let value = input.get(json_key).or_else(|| {
                    input
                        .iter()
                        .find(|(name, _)| name.eq_ignore_ascii_case(json_key))
                        .map(|(_, v)| v)
                });
                fields.insert(
                    key.clone(),
                    match value {
                        Some(v) => decode_json(v, field)?,
                        None => json_zero(field),
                    },
                );
            }
            Value::Object(fields)
        }
        "slice" | "array" => Value::Array(
            value
                .as_array()
                .ok_or_else(|| bad("invalid body"))?
                .iter()
                .map(|v| decode_json(v, &schema["element"]))
                .collect::<Result<_, _>>()?,
        ),
        "map" => Value::Object(
            value
                .as_object()
                .ok_or_else(|| bad("invalid body"))?
                .iter()
                .map(|(key, v)| Ok((key.clone(), decode_json(v, &schema["element"])?)))
                .collect::<Result<_, MutationError>>()?,
        ),
        "string" if value.is_string() => value.clone(),
        "bool" if value.is_boolean() => value.clone(),
        "int" | "int64" if value.as_i64().is_some() => value.clone(),
        _ => return Err(bad("invalid body")),
    })
}

fn normalize(path: &str, mut value: Value) -> Result<Value, MutationError> {
    // Null optional fields are omitted by Go's YAML encoder before reloading.
    strip_null_weight(&mut value);
    let field = path.trim_start_matches('/');
    let bytes = serde_json::to_vec(&json!({field:value})).expect("config JSON");
    let config = Config::parse_yaml(&bytes).map_err(|_| bad("invalid body"))?;
    Ok(project(
        &config.value[field],
        &SCHEMA["schema"]["fields"][field],
        Projection::Yaml,
    ))
}

fn strip_null_weight(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            if fields.get("weight").is_some_and(Value::is_null) {
                fields.remove("weight");
            }
            for value in fields.values_mut() {
                strip_null_weight(value);
            }
        }
        Value::Array(items) => {
            for value in items {
                strip_null_weight(value);
            }
        }
        _ => {}
    }
}

fn validate_weight(value: &Value, field: Option<&str>) -> Result<(), MutationError> {
    if value.is_null() {
        return Ok(());
    }
    let number = value
        .as_i64()
        .ok_or_else(|| bad("weight must be an integer"))?;
    if number > 1_000_000 {
        return Err(bad(&format!(
            "{}weight must not exceed 1000000",
            field.map(|field| format!("{field}: ")).unwrap_or_default()
        )));
    }
    Ok(())
}

fn trim_fields(entry: &mut Value, fields: &[&str]) {
    for field in fields {
        if let Some(raw) = entry[*field].as_str() {
            entry[*field] = Value::from(raw.trim());
        }
    }
}

fn normalize_entry(path: &str, entry: &mut Value) {
    if !matches!(
        path,
        "/gemini-api-key" | "/interactions-api-key" | "/openai-compatibility"
    ) {
        trim_fields(entry, &["api-key", "base-url", "proxy-url"]);
        if let Some(models) = entry["models"].as_array_mut() {
            models.retain_mut(|model| {
                trim_fields(model, &["name", "alias"]);
                if path == "/vertex-api-key" {
                    model["name"] != "" && model["alias"] != ""
                } else {
                    model["name"] != "" || model["alias"] != ""
                }
            });
        }
    }
    if path == "/openai-compatibility" {
        if let Some(keys) = entry["api-key-entries"].as_array_mut() {
            for key in keys {
                trim_fields(key, &["api-key"]);
            }
        }
    }
    if path == "/meta-api-key"
        && entry["base-url"]
            .as_str()
            .is_none_or(|v| v.trim().is_empty())
    {
        entry["base-url"] = Value::from("https://api.meta.ai/v1");
    }
}

fn validate_fingerprint(entry: &Value, field: &str) -> Result<(), MutationError> {
    let raw = entry["fingerprint-profile"].as_str().unwrap_or("").trim();
    if !matches!(
        raw.to_ascii_lowercase().as_str(),
        "" | "claude-code-cli" | "oauth-cli"
    ) {
        return Err(bad(&format!(
            "{field}: unsupported fingerprint-profile {raw:?} (supported: \"claude-code-cli\" or empty)"
        )));
    }
    Ok(())
}

fn mutate(
    operation: super::LegacyOperation,
    path: &str,
    verb: &str,
    query: &HashMap<String, String>,
    body: Value,
    current: &Config,
) -> Result<Value, MutationError> {
    use super::LegacyOperation::*;
    if operation == DeleteProxyURL {
        return Ok(Value::from(""));
    }
    if !is_provider(path) && !path.starts_with("/oauth-") && path != "/api-keys" {
        let value = body
            .get("value")
            .filter(|v| !v.is_null())
            .ok_or_else(|| bad("invalid body"))?;
        if operation == PutRoutingStrategy {
            let raw = value.as_str().ok_or_else(|| bad("invalid body"))?;
            return routing_strategy(raw)
                .map(Value::from)
                .ok_or_else(|| bad("invalid strategy"));
        }
        if operation == PutProxyURL {
            return value
                .as_str()
                .map(Value::from)
                .ok_or_else(|| bad("invalid body"));
        }
        if matches!(
            operation,
            PutLogsMaxTotalSizeMB
                | PutErrorLogsMaxFiles
                | PutRequestRetry
                | PutMaxRetryCredentials
                | PutMaxRetryInterval
        ) {
            let number = value.as_i64().ok_or_else(|| bad("invalid body"))?;
            return Ok(Value::from(
                if number < 0 && matches!(operation, PutLogsMaxTotalSizeMB | PutErrorLogsMaxFiles) {
                    if operation == PutErrorLogsMaxFiles {
                        10
                    } else {
                        0
                    }
                } else {
                    number
                },
            ));
        }
        return value
            .as_bool()
            .map(Value::Bool)
            .ok_or_else(|| bad("invalid body"));
    }
    let schema = &SCHEMA["schema"]["fields"][path.trim_start_matches('/')];
    let value = current.value.pointer(path).cloned().unwrap_or(Value::Null);
    if path.starts_with("/oauth-") {
        return mutate_oauth(path, verb, query, body, value, schema);
    }
    let mut list = value.as_array().cloned().unwrap_or_default();
    if path == "/api-keys" {
        match verb {
            "PUT" => {
                let input = if body.is_array() || body.is_null() {
                    &body
                } else {
                    body.get("items")
                        .filter(|v| v.as_array().is_some_and(|v| !v.is_empty()))
                        .ok_or_else(|| bad("invalid body"))?
                };
                return decode_json(input, schema);
            }
            "PATCH" => {
                let object = body.as_object().ok_or_else(|| bad("invalid body"))?;
                for field in ["old", "new", "value"] {
                    if object
                        .get(field)
                        .is_some_and(|v| !v.is_null() && !v.is_string())
                    {
                        return Err(bad("invalid body"));
                    }
                }
                if object
                    .get("index")
                    .is_some_and(|v| !v.is_null() && v.as_i64().is_none())
                {
                    return Err(bad("invalid body"));
                }
                if let Some(index) = body["index"]
                    .as_u64()
                    .and_then(|i| usize::try_from(i).ok())
                    .filter(|i| *i < list.len())
                    && let Some(value) = body["value"].as_str()
                {
                    list[index] = Value::from(value);
                } else if let (Some(old), Some(new)) = (body["old"].as_str(), body["new"].as_str())
                {
                    if let Some(target) = list.iter_mut().find(|v| v.as_str() == Some(old)) {
                        *target = Value::from(new);
                    } else {
                        list.push(Value::from(new));
                    }
                } else {
                    return Err(bad("missing fields"));
                }
            }
            "DELETE" => {
                if let Some(index) = query
                    .get("index")
                    .and_then(|v| v.parse::<usize>().ok())
                    .filter(|i| *i < list.len())
                {
                    list.remove(index);
                } else if let Some(value) = query
                    .get("value")
                    .map(|v| v.trim())
                    .filter(|v| !v.is_empty())
                {
                    list.retain(|v| v.as_str().unwrap_or("").trim() != value);
                } else {
                    return Err(bad("missing index or value"));
                }
            }
            _ => return Err(bad("invalid body")),
        }
        return Ok(Value::Array(list));
    }
    match verb {
        "PUT" => {
            let input = if body.is_array() || body.is_null() {
                &body
            } else {
                body.get("items")
                    .filter(|v| v.as_array().is_some_and(|v| !v.is_empty()))
                    .ok_or_else(|| bad("invalid body"))?
            };
            let mut input = input.clone();
            if path == "/openai-compatibility"
                && let Some(groups) = input.as_array_mut()
            {
                for group in groups {
                    if let Some(fields) = group.as_object_mut()
                        && let Some(keys) = fields.remove("keys")
                    {
                        fields.insert("api-key-entries".to_owned(), keys);
                    }
                }
            }
            let decoded = decode_json(&input, schema)?;
            let mut replacement = decoded.as_array().cloned().unwrap_or_default();
            for (index, entry) in replacement.iter_mut().enumerate() {
                if path == "/claude-api-key"
                    && entry["cloak"]["mode"]
                        .as_str()
                        .is_none_or(|v| v.trim().is_empty())
                {
                    let matches: Vec<_> = list
                        .iter()
                        .filter(|old| {
                            ["api-key", "base-url", "prefix", "proxy-url"]
                                .iter()
                                .all(|field| {
                                    old[*field].as_str().unwrap_or("").trim()
                                        == entry[*field].as_str().unwrap_or("").trim()
                                })
                        })
                        .collect();
                    if matches.len() == 1
                        && matches[0]["cloak"]["mode"]
                            .as_str()
                            .is_some_and(|v| !v.is_empty())
                    {
                        if !entry["cloak"].is_object() {
                            entry["cloak"] = json!({});
                        }
                        entry["cloak"]["mode"] = matches[0]["cloak"]["mode"].clone();
                    }
                }
                normalize_entry(path, entry);
                if matches!(
                    path,
                    "/codex-api-key" | "/xai-api-key" | "/openai-compatibility"
                ) && entry["base-url"].as_str().unwrap_or("").trim().is_empty()
                {
                    continue;
                }
                if path == "/vertex-api-key" && entry["api-key"] == "" {
                    return Err(bad(&format!("vertex-api-key[{index}].api-key is required")));
                }
                if path == "/openai-compatibility" {
                    if let Some(keys) = entry["api-key-entries"].as_array() {
                        for (key_index, key) in keys.iter().enumerate() {
                            validate_weight(
                                &key["weight"],
                                Some(&format!(
                                    "openai-compatibility[{index}].api-key-entries[{key_index}].weight"
                                )),
                            )?;
                        }
                    }
                } else {
                    validate_weight(
                        &entry["weight"],
                        Some(&format!("{}[{index}].weight", path.trim_start_matches('/'))),
                    )?;
                }
                if path == "/claude-api-key" {
                    validate_fingerprint(
                        entry,
                        &format!("claude-api-key[{index}].fingerprint-profile"),
                    )?;
                }
            }
            list = replacement;
        }
        "PATCH" => {
            let patch = body["value"]
                .as_object()
                .ok_or_else(|| bad("invalid body"))?;
            if body
                .get("index")
                .is_some_and(|v| !v.is_null() && v.as_i64().is_none())
            {
                return Err(bad("invalid body"));
            }
            let match_field = if path == "/openai-compatibility" {
                "name"
            } else {
                "match"
            };
            if body
                .get(match_field)
                .is_some_and(|v| !v.is_null() && !v.is_string())
            {
                return Err(bad("invalid body"));
            }
            let index = if let Some(index) = body["index"]
                .as_u64()
                .and_then(|i| usize::try_from(i).ok())
                .filter(|i| *i < list.len())
            {
                index
            } else {
                let identity = body[match_field].as_str().unwrap_or("").trim();
                let field = if path == "/openai-compatibility" {
                    "name"
                } else {
                    "api-key"
                };
                let matches: Vec<_> = list
                    .iter()
                    .enumerate()
                    .filter(|(_, entry)| {
                        entry[field].as_str().unwrap_or("") == identity
                            && (!matches!(path, "/gemini-api-key" | "/interactions-api-key")
                                || query.get("base-url").is_none_or(|base| {
                                    entry["base-url"].as_str().unwrap_or("").trim() == base.trim()
                                }))
                    })
                    .map(|(i, _)| i)
                    .collect();
                if matches.len() > 1 && matches!(path, "/gemini-api-key" | "/interactions-api-key")
                {
                    return Err(bad("multiple items match; index is required"));
                }
                *matches.first().ok_or_else(|| missing("item not found"))?
            };
            let mut entry = list[index].clone();
            let identity_changed =
                ["api-key", "base-url", "prefix", "proxy-url"]
                    .iter()
                    .any(|field| {
                        patch
                            .get(*field)
                            .and_then(Value::as_str)
                            .is_some_and(|v| v.trim() != entry[*field].as_str().unwrap_or(""))
                    });
            let fields = schema["element"]["fields"]
                .as_object()
                .expect("credential fields");
            for (key, value) in patch {
                let allowed = match key.as_str() {
                    "api-key" | "weight" | "proxy-url" | "excluded-models" => {
                        path != "/openai-compatibility"
                    }
                    "priority" | "prefix" | "base-url" | "headers" | "disable-cooling"
                    | "request-retry" => true,
                    "models" => !matches!(path, "/gemini-api-key" | "/interactions-api-key"),
                    "request-scoped-errors" => path != "/vertex-api-key",
                    "name" | "disabled" | "api-key-entries" | "support-prompt-cache-key" => {
                        path == "/openai-compatibility"
                    }
                    "fingerprint-profile" | "rebuild-mid-system-message" => {
                        path == "/claude-api-key"
                    }
                    "alpha-search" | "disable-codex-cloaking" => path == "/codex-api-key",
                    "websockets" => path == "/xai-api-key",
                    "cloak" => false,
                    _ => false,
                };
                if !allowed {
                    continue;
                }
                if value.is_null()
                    && !matches!(
                        key.as_str(),
                        "weight" | "disable-cooling" | "disable-codex-cloaking"
                    )
                {
                    continue;
                }
                if key == "weight" {
                    validate_weight(value, None)?;
                }
                if matches!(key.as_str(), "disable-cooling" | "disable-codex-cloaking")
                    && !value.is_null()
                    && !value.is_boolean()
                {
                    return Err(bad(&format!("{key} must be a boolean or null")));
                }
                let mut value = decode_json(value, &fields[key])?;
                if value.is_string() {
                    value = Value::from(value.as_str().expect("string").trim());
                }
                entry[key] = value;
            }
            if path == "/claude-api-key" {
                validate_fingerprint(&entry, "fingerprint-profile")?;
                if let Some(cloak) = patch.get("cloak") {
                    if cloak.is_null() {
                        entry["cloak"] = Value::Null;
                    } else {
                        let object = cloak
                            .as_object()
                            .ok_or_else(|| bad("invalid cloak config"))?;
                        let mut next = if identity_changed || !entry["cloak"].is_object() {
                            json!({})
                        } else {
                            entry["cloak"].clone()
                        };
                        for field in ["mode", "strict-mode", "sensitive-words", "cache-user-id"] {
                            if let Some(value) = object.get(field).filter(|v| !v.is_null()) {
                                let decoded = decode_json(value, &fields["cloak"]["fields"][field])
                                    .map_err(|_| bad("invalid cloak config"))?;
                                if field == "mode"
                                    && decoded.as_str().unwrap_or("").trim().is_empty()
                                    && !identity_changed
                                {
                                    continue;
                                }
                                next[field] = decoded;
                            }
                        }
                        entry["cloak"] = next;
                    }
                } else if identity_changed && entry["cloak"].is_object() {
                    entry["cloak"]["mode"] = Value::from("");
                }
            }
            if path == "/openai-compatibility" {
                if let Some(keys) = entry["api-key-entries"].as_array() {
                    for (i, key) in keys.iter().enumerate() {
                        validate_weight(
                            &key["weight"],
                            Some(&format!("api-key-entries[{i}].weight")),
                        )?;
                    }
                }
            }
            normalize_entry(path, &mut entry);
            if path == "/vertex-api-key" && entry["api-key"] == "" {
                list.remove(index);
            } else {
                list[index] = entry;
            }
        }
        "DELETE" => {
            let name = if path == "/openai-compatibility" {
                "name"
            } else {
                "api-key"
            };
            if let Some(identity) = query
                .get(name)
                .map(|v| if name == "name" { v.as_str() } else { v.trim() })
                .filter(|v| !v.is_empty())
            {
                let base = query.get("base-url").map(|v| v.trim());
                let matches: Vec<_> = list
                    .iter()
                    .enumerate()
                    .filter(|(_, v)| {
                        v[name].as_str().unwrap_or("").trim() == identity
                            && base.is_none_or(|base| {
                                v["base-url"].as_str().unwrap_or("").trim() == base
                            })
                    })
                    .map(|(i, _)| i)
                    .collect();
                if name != "name" && matches.len() > 1 && base.is_none() {
                    return Err(bad("multiple items match api-key; base-url is required"));
                }
                if matches!(path, "/gemini-api-key" | "/interactions-api-key") {
                    if matches.is_empty() {
                        return Err(missing("item not found"));
                    }
                    if matches.len() > 1 {
                        return Err(bad("multiple items match; index is required"));
                    }
                }
                for index in matches.into_iter().rev() {
                    list.remove(index);
                }
            } else if let Some(index) = query
                .get("index")
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|i| *i < list.len())
            {
                list.remove(index);
            } else {
                return Err(bad(if name == "name" {
                    "missing name or index"
                } else {
                    "missing api-key or index"
                }));
            }
        }
        _ => return Err(bad("invalid body")),
    }
    normalize(path, Value::Array(list))
}

fn mutate_oauth(
    path: &str,
    verb: &str,
    query: &HashMap<String, String>,
    body: Value,
    current: Value,
    schema: &Value,
) -> Result<Value, MutationError> {
    if verb == "PUT" {
        let input = if body.is_null()
            || body
                .as_object()
                .is_some_and(|v| v.values().all(|v| v.is_null() || v.is_array()))
        {
            &body
        } else {
            body.get("items").ok_or_else(|| bad("invalid body"))?
        };
        return normalize(path, decode_json(input, schema)?);
    }
    let excluded = path == "/oauth-excluded-models";
    let label = if excluded { "provider" } else { "channel" };
    let raw = if verb == "DELETE" {
        query
            .get(label)
            .filter(|v| !v.trim().is_empty())
            .or_else(|| query.get("provider"))
            .map(String::as_str)
    } else {
        for key in ["provider", "channel"] {
            if body
                .get(key)
                .is_some_and(|v| !v.is_null() && !v.is_string())
            {
                return Err(bad("invalid body"));
            }
        }
        if excluded {
            body["provider"].as_str()
        } else {
            body.get("channel")
                .filter(|v| !v.is_null())
                .and_then(Value::as_str)
                .or_else(|| body["provider"].as_str())
        }
    };
    if excluded && verb == "PATCH" && raw.is_none() {
        return Err(bad("invalid body"));
    }
    let key = raw.unwrap_or("").trim().to_ascii_lowercase();
    if key.is_empty() {
        return Err(bad(&format!(
            "{} {label}",
            if verb == "DELETE" {
                "missing"
            } else {
                "invalid"
            }
        )));
    }
    let mut entries = current.as_object().cloned().unwrap_or_default();
    let normalized = if verb == "DELETE" {
        Value::Null
    } else {
        let field = if excluded {
            "models"
        } else if path == "/oauth-model-alias" {
            "aliases"
        } else {
            "rules"
        };
        let value = decode_json(&body[field], &schema["element"])?;
        normalize(path, json!({key.clone():value}))?[&key].clone()
    };
    if normalized.as_array().is_none_or(Vec::is_empty) {
        if entries.remove(&key).is_none() {
            return Err(missing(&format!("{label} not found")));
        }
    } else {
        entries.insert(key, normalized);
    }
    Ok(if entries.is_empty() {
        Value::Null
    } else {
        Value::Object(entries)
    })
}

fn response(status: StatusCode, value: Value) -> Response<Body> {
    let mut response = Response::new(Body::from(value.to_string()));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
}
fn response_key(operation: super::LegacyOperation) -> &'static str {
    use super::LegacyOperation::*;
    match operation {
        GetDebug | PutDebug => "debug",
        GetLoggingToFile | PutLoggingToFile => "logging-to-file",
        GetLogsMaxTotalSizeMB | PutLogsMaxTotalSizeMB => "logs-max-total-size-mb",
        GetErrorLogsMaxFiles | PutErrorLogsMaxFiles => "error-logs-max-files",
        GetUsageStatisticsEnabled | PutUsageStatisticsEnabled => "usage-statistics-enabled",
        GetRequestLog | PutRequestLog => "request-log",
        GetWebsocketAuth | PutWebsocketAuth => "ws-auth",
        GetRequestRetry | PutRequestRetry => "request-retry",
        GetMaxRetryCredentials | PutMaxRetryCredentials => "max-retry-credentials",
        GetMaxRetryInterval | PutMaxRetryInterval => "max-retry-interval",
        GetForceModelPrefix | PutForceModelPrefix => "force-model-prefix",
        GetRoutingStrategy | PutRoutingStrategy => "strategy",
        GetProxyURL | PutProxyURL | DeleteProxyURL => "proxy-url",
        GetSwitchProject | PutSwitchProject => "switch-project",
        GetSwitchPreviewModel | PutSwitchPreviewModel => "switch-preview-model",
        GetAPIKeys | PutAPIKeys | PatchAPIKeys | DeleteAPIKeys => "api-keys",
        GetGeminiKeys | PutGeminiKeys | PatchGeminiKey | DeleteGeminiKey => "gemini-api-key",
        GetInteractionsKeys
        | PutInteractionsKeys
        | PatchInteractionsKey
        | DeleteInteractionsKey => "interactions-api-key",
        GetClaudeKeys | PutClaudeKeys | PatchClaudeKey | DeleteClaudeKey => "claude-api-key",
        GetCodexKeys | PutCodexKeys | PatchCodexKey | DeleteCodexKey => "codex-api-key",
        GetXAIKeys | PutXAIKeys | PatchXAIKey | DeleteXAIKey => "xai-api-key",
        GetMetaKeys | PutMetaKeys | PatchMetaKey | DeleteMetaKey => "meta-api-key",
        GetOpenAICompat | PutOpenAICompat | PatchOpenAICompat | DeleteOpenAICompat => {
            "openai-compatibility"
        }
        GetVertexCompatKeys
        | PutVertexCompatKeys
        | PatchVertexCompatKey
        | DeleteVertexCompatKey => "vertex-api-key",
        GetOAuthExcludedModels
        | PutOAuthExcludedModels
        | PatchOAuthExcludedModels
        | DeleteOAuthExcludedModels => "oauth-excluded-models",
        GetOAuthModelAlias | PutOAuthModelAlias | PatchOAuthModelAlias | DeleteOAuthModelAlias => {
            "oauth-model-alias"
        }
        _ => "oauth-request-scoped-errors",
    }
}

pub(super) fn strip_auth_indexes(parts: &[String], value: &mut Value) {
    if parts.is_empty() {
        if let Some(providers) = value.get_mut("api-keys").and_then(Value::as_object_mut) {
            for groups in providers.values_mut() {
                strip_group_indexes(groups);
            }
        }
    } else if parts[0] == "api-keys" {
        if parts.len() == 1 {
            if let Some(providers) = value.as_object_mut() {
                for groups in providers.values_mut() {
                    strip_group_indexes(groups);
                }
            }
        } else {
            strip_group_indexes(value);
        }
    }
}

fn strip_group_indexes(groups: &mut Value) {
    match groups {
        Value::Array(groups) => {
            for group in groups {
                strip_group_indexes(group);
            }
        }
        Value::Object(group) => {
            group.remove("auth_index");
            group.remove("auth-index");
            if let Some(keys) = group.get_mut("keys").and_then(Value::as_array_mut) {
                for key in keys {
                    if let Some(key) = key.as_object_mut() {
                        key.remove("auth_index");
                        key.remove("auth-index");
                    }
                }
            }
        }
        _ => {}
    }
}
