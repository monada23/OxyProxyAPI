use super::{inference::direct_json, request::PublicRequest, state::PublicState};
use crate::{
    plugin::{CompletionOutcome, RequestCompletion, RequestInterceptors},
    registry::{ModelInfo, model_projection},
};
use axum::response::Response;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use http::StatusCode;
use serde_json::{Value, json};
use std::borrow::Cow;
const CLAUDE_DD_PREFIX: &str = "claude-fable-5-dd-";

pub fn resolve_claude_model(id: &str) -> Cow<'_, str> {
    let (base, suffix) = match id.rfind('(').filter(|_| id.ends_with(')')) {
        Some(index) => (&id[..index], &id[index..]),
        None => (id, ""),
    };
    match base
        .strip_prefix(CLAUDE_DD_PREFIX)
        .filter(|s| !s.is_empty())
    {
        Some(encoded) => Cow::Owned(encoded.chars().rev().chain(suffix.chars()).collect()),
        None => Cow::Borrowed(id),
    }
}

pub fn claude_catalog(mut models: Vec<Value>, disable_cloaking: bool) -> Value {
    if !disable_cloaking {
        for model in &mut models {
            if let Some(id) = model
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty() && !s.starts_with("claude-"))
            {
                model["id"] = Value::from(format!(
                    "{CLAUDE_DD_PREFIX}{}",
                    id.chars().rev().collect::<String>()
                ));
            }
        }
    }
    models.sort_by(|a, b| {
        a.get("display_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .cmp(b.get("display_name").and_then(Value::as_str).unwrap_or(""))
            .then_with(|| {
                a.get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .cmp(b.get("id").and_then(Value::as_str).unwrap_or(""))
            })
    });
    let first = models
        .first()
        .and_then(|m| m.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let last = models
        .last()
        .and_then(|m| m.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("");
    json!({"data":models,"has_more":false,"first_id":first,"last_id":last})
}

pub fn gemini_catalog(mut models: Vec<Value>) -> Value {
    for model in &mut models {
        if let Some(name) = model
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
        {
            if !name.starts_with("models/") {
                model["name"] = Value::from(format!("models/{name}"));
            }
            for key in ["displayName", "description"] {
                if model
                    .get(key)
                    .and_then(Value::as_str)
                    .is_none_or(|s| s.is_empty())
                {
                    model[key] = Value::from(name.as_str());
                }
            }
        }
        if model.get("supportedGenerationMethods").is_none() {
            model["supportedGenerationMethods"] = json!(["generateContent"]);
        }
    }
    json!({"models":models})
}

pub fn select_model_detail(catalog: &Value, id: &str) -> Result<Value, (StatusCode, Value)> {
    if !catalog.is_object() {
        return Err((
            StatusCode::BAD_GATEWAY,
            json!({"error":{"message":"Invalid model catalog","type":"api_error"}}),
        ));
    }
    for field in ["data", "models"] {
        let Some(items) = catalog.get(field) else {
            continue;
        };
        let Some(items) = items.as_array() else {
            return Err((
                StatusCode::BAD_GATEWAY,
                json!({"error":{"message":"Invalid model catalog","type":"api_error"}}),
            ));
        };
        if let Some(item) = items.iter().find(|m| {
            m.get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| m.get("slug").and_then(Value::as_str))
                == Some(id)
        }) {
            return Ok(item.clone());
        }
    }
    Err((
        StatusCode::NOT_FOUND,
        json!({"error":{"message":"Model not found","type":"invalid_request_error","code":"model_not_found"}}),
    ))
}

pub fn find_gemini_detail(catalog: &Value, id: &str) -> Option<Value> {
    catalog
        .get("models")?
        .as_array()?
        .iter()
        .find(|model| {
            model
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| {
                    name.strip_prefix("models/").unwrap_or(name)
                        == id.strip_prefix("models/").unwrap_or(id)
                })
        })
        .cloned()
}

pub(crate) async fn catalog_response(
    state: &PublicState,
    request: &PublicRequest,
    detail: Option<&str>,
    format: &str,
) -> Response {
    let client_version = (format == "openai")
        .then(|| {
            request
                .inbound_query()
                .iter()
                .find(|(name, _)| name == "client_version")
                .map(|(_, value)| value.as_str())
        })
        .flatten();
    let grok = format == "openai"
        && request
            .inbound_headers()
            .get("user-agent")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.to_ascii_lowercase().contains("grok-shell"));
    let claude = format == "openai"
        && client_version.is_none()
        && !grok
        && (request
            .inbound_headers()
            .get("anthropic-version")
            .is_some_and(|v| !v.is_empty())
            || request
                .inbound_headers()
                .get("user-agent")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.starts_with("claude-cli")));
    let format = if claude { "claude" } else { format };
    let home = request.home.is_some();
    let models = if let Some(client) = &request.home {
        let headers = request
            .inbound_headers()
            .keys()
            .map(|name| {
                (
                    name.as_str().trim().to_ascii_lowercase(),
                    request
                        .inbound_headers()
                        .get_all(name)
                        .iter()
                        .filter_map(|value| value.to_str().ok())
                        .map(str::trim)
                        .collect::<Vec<_>>()
                        .join(", "),
                )
            })
            .collect();
        let mut query = BTreeMap::<String, String>::new();
        for (name, value) in request.inbound_query() {
            let name = name.trim().to_ascii_lowercase();
            if name.is_empty() {
                continue;
            }
            query
                .entry(name)
                .and_modify(|existing| {
                    existing.push_str(", ");
                    existing.push_str(value.trim());
                })
                .or_insert_with(|| value.trim().to_owned());
        }
        let raw = match client
            .get_models(headers, query, &CancellationToken::new())
            .await
        {
            Ok(raw) => raw,
            Err(error) => {
                return direct_json(
                    state,
                    request,
                    StatusCode::BAD_GATEWAY,
                    &json!({"error":{"message":error.to_string(),"type":"server_error"}}),
                )
                .await;
            }
        };
        let value = match serde_json::from_slice::<Value>(&raw) {
            Ok(value) => value,
            Err(error) => return direct_json(state,request,StatusCode::BAD_GATEWAY,&json!({"error":{"message":format!("parse home models payload: {error}"),"type":"server_error"}})).await,
        };
        if let Some(kind) = value
            .pointer("/error/type")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            let status = if matches!(kind, "no_credentials" | "invalid_credential") {
                StatusCode::UNAUTHORIZED
            } else {
                StatusCode::BAD_GATEWAY
            };
            let message = value
                .pointer("/error/message")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .unwrap_or("home models request failed");
            return direct_json(
                state,
                request,
                status,
                &json!({"error":{"message":message,"type":"authentication_error"}}),
            )
            .await;
        }
        match home_models(&value) {
            Ok(models) => models,
            Err(message) => {
                return direct_json(
                    state,
                    request,
                    StatusCode::BAD_GATEWAY,
                    &json!({"error":{"message":message,"type":"server_error"}}),
                )
                .await;
            }
        }
    } else {
        state
            .coordinator
            .registry
            .available(&request.scope, Instant::now())
    };
    let values: Vec<Value> = models
        .iter()
        .map(|model| model_projection(model, format))
        .collect();
    let disable_cloaking = state
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get("claude-code.disable-cloaking-model-list")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut catalog = if grok {
        json!({"object":"list","data":models.iter().map(|model| {
            let mut entry = json!({"id":model.id,"model":model.id,"name":model.metadata.get("display_name").and_then(Value::as_str).filter(|name| !name.is_empty()).unwrap_or(&model.id),"api_backend":"responses","supported_in_api":true});
            if let Some(context) = model.metadata.get("context_length").filter(|value| value.as_i64().is_some_and(|n| n>0)) { entry["context_window"] = context.clone(); }
            if !home && let Some(thinking) = &model.thinking {
                let efforts:Vec<_> = thinking.levels.iter().map(|level|level.trim()).filter(|level|!level.is_empty()).map(|level|json!({"value":level})).collect();
                if !efforts.is_empty() { entry["reasoning_efforts"] = json!(efforts); }
            }
            entry
        }).collect::<Vec<_>>()})
    } else if let Some(version) = client_version {
        codex_catalog(state, request, &models, home, version)
    } else {
        match format {
            "muse-code" => super::auxiliary::models::catalog(state, request, &models, home),
            "claude" => claude_catalog(values, disable_cloaking),
            "gemini" => {
                let values = if home {
                    values
                        .into_iter()
                        .map(|mut model| {
                            model["description"] = model
                                .get("displayName")
                                .filter(|v| v.as_str().is_some_and(|s| !s.is_empty()))
                                .cloned()
                                .unwrap_or_else(|| model["name"].clone());
                            model["supportedGenerationMethods"] = json!(["generateContent"]);
                            model
                        })
                        .collect()
                } else {
                    values
                };
                if detail.is_some() && !home {
                    let values = values
                        .into_iter()
                        .map(|mut model| {
                            if let Some(name) = model["name"]
                                .as_str()
                                .filter(|name| !name.starts_with("models/"))
                                .map(str::to_owned)
                            {
                                model["name"] = json!(format!("models/{name}"));
                            }
                            model
                        })
                        .collect::<Vec<_>>();
                    json!({"models":values})
                } else {
                    gemini_catalog(values)
                }
            }
            _ => json!({"object":"list","data":values.iter().map(|model|{
            let mut result=json!({"id":model["id"],"object":model["object"]});
            for key in ["created","owned_by"] {if let Some(value)=model.get(key).filter(|v| !home || key!="owned_by" || v.as_str().is_some_and(|s|!s.is_empty())) {result[key]=value.clone();}}
            result
        }).collect::<Vec<_>>() }),
        }
    };
    if format == "gemini" {
        catalog.sort_all_objects();
    }
    let mut body = Bytes::from(catalog.to_string());
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    let plugins = Arc::clone(&state.plugins.read().unwrap_or_else(|e| e.into_inner()));
    let context = request.context("", request.path.clone(), format, format);
    let interceptor_format = if format == "muse-code" {
        "openai"
    } else {
        format
    };
    let mut metadata = BTreeMap::new();
    if !context.caller_scope.is_empty() {
        metadata.insert("caller_scope".into(), json!(context.caller_scope));
    }
    let provider = context.access.provider.trim();
    if !provider.is_empty() {
        metadata.insert("access_provider".into(), json!(provider));
    }
    if !context.access.metadata.is_empty() {
        metadata.insert(
            "frontend_auth_metadata".into(),
            json!(context.access.metadata),
        );
    }
    let started = chrono::Utc::now();
    for plugin in plugins.iter().filter(|p| {
        (detail.is_none() || format != "gemini")
            && p.is_active()
            && p.registration
                .capabilities
                .get("response_interceptor")
                .and_then(Value::as_bool)
                == Some(true)
    }) {
        let request_headers: BTreeMap<String, Vec<String>> = request
            .headers
            .keys()
            .map(|name| {
                (
                    name.to_string(),
                    request
                        .headers
                        .get_all(name)
                        .iter()
                        .filter_map(|v| v.to_str().ok())
                        .map(str::to_owned)
                        .collect(),
                )
            })
            .collect();
        let response_headers: BTreeMap<String, Vec<String>> = headers
            .keys()
            .map(|name| {
                (
                    name.to_string(),
                    headers
                        .get_all(name)
                        .iter()
                        .filter_map(|v| v.to_str().ok())
                        .map(str::to_owned)
                        .collect(),
                )
            })
            .collect();
        let input = json!({"Kind":"model_list","RequestID":request.request_id.to_string(),"SourceFormat":interceptor_format,"Model":"","RequestedModel":"","Stream":false,"RequestHeaders":request_headers,"ResponseHeaders":response_headers,"OriginalRequest":null,"RequestBody":null,"Body":STANDARD.encode(&body),"StatusCode":200,"Metadata":if metadata.is_empty() { None } else { Some(&metadata) }});
        match plugin
            .invoke_with_context(
                CancellationToken::new(),
                "response.intercept_after",
                input,
                context.clone(),
            )
            .await
        {
            Ok(result) => {
                if let Some(value) = result
                    .get("Body")
                    .and_then(Value::as_str)
                    .and_then(|v| STANDARD.decode(v).ok())
                    .filter(|v| !v.is_empty())
                {
                    body = Bytes::from(value);
                }
                if let Some(values) = result.get("Headers").and_then(Value::as_object) {
                    for (name, values) in values {
                        if let Ok(name) = HeaderName::from_bytes(name.as_bytes()) {
                            let parsed = values
                                .as_array()
                                .into_iter()
                                .flatten()
                                .filter_map(Value::as_str)
                                .map(HeaderValue::from_str)
                                .collect::<Result<Vec<_>, _>>();
                            if let Ok(parsed) = parsed {
                                headers.remove(&name);
                                for value in parsed {
                                    headers.append(name.clone(), value);
                                }
                            }
                        }
                    }
                }
            }
            Err(error) => tracing::warn!(%error,"model catalog interceptor failed"),
        }
    }
    let (status, mut value) = if let Some(id) = detail {
        match serde_json::from_slice::<Value>(&body) {
            Ok(catalog) if format == "gemini" => match find_gemini_detail(&catalog, id) {
                Some(value) => (StatusCode::OK, value),
                None => (
                    StatusCode::NOT_FOUND,
                    json!({"error":{"message":"Not Found","type":"not_found"}}),
                ),
            },
            Ok(catalog) => match select_model_detail(&catalog, id) {
                Ok(value) => (StatusCode::OK, value),
                Err(value) => value,
            },
            Err(_) => (
                StatusCode::BAD_GATEWAY,
                json!({"error":{"message":"Invalid model catalog","type":"api_error"}}),
            ),
        }
    } else {
        (StatusCode::OK, Value::Null)
    };
    if detail.is_some() {
        if format == "gemini" {
            value.sort_all_objects();
        }
        body = Bytes::from(value.to_string());
    }
    if detail.is_none() || format != "gemini" {
        RequestInterceptors::new(plugins)
            .complete(RequestCompletion {
                request_id: request.request_id.to_string(),
                trace_id: context.trace_id.to_string(),
                source_format: interceptor_format.into(),
                model: String::new(),
                requested_model: String::new(),
                stream: false,
                outcome: if status.is_success() {
                    CompletionOutcome::Succeeded
                } else {
                    CompletionOutcome::Failed
                },
                status_code: status.as_u16(),
                error: String::new(),
                started_at: started,
                completed_at: chrono::Utc::now(),
                metadata,
            })
            .await;
    }
    let mut response = Response::new(axum::body::Body::from(body.clone()));
    *response.status_mut() = status;
    *response.headers_mut() = crate::http::common::filtered_upstream_headers(&headers);
    request.capture_response(status, response.headers(), &body);
    request.finish_capture(state).await;
    response
}

pub(super) fn home_models(value: &Value) -> Result<Vec<Arc<ModelInfo>>, String> {
    let sections = value
        .as_object()
        .ok_or("home models payload is not an object")?;
    if sections.contains_key("error") {
        return Err("home models payload contains an error envelope".into());
    }
    let mut names: Vec<_> = sections.keys().collect();
    names.sort();
    let mut index = HashMap::<String, usize>::new();
    let mut models: Vec<ModelInfo> = Vec::new();
    let mut records = false;
    for name in names {
        let values = sections[name]
            .as_array()
            .ok_or_else(|| format!("home models section {name:?} is not an array"))?;
        records |= !values.is_empty();
        for value in values {
            let value = value
                .as_object()
                .ok_or("parse home models payload: model must be an object")?;
            let id = value
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .or_else(|| {
                    value
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .map(|v| v.strip_prefix("models/").unwrap_or(v))
                })
                .unwrap_or("");
            if id.is_empty() {
                continue;
            }
            let mut model = ModelInfo {
                id: Arc::from(id),
                ..Default::default()
            };
            model.created = value.get("created").and_then(Value::as_i64).unwrap_or(0);
            model.owned_by = Arc::from(
                value
                    .get("owned_by")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim(),
            );
            model.metadata.insert("_home_routes".into(),json!([{"provider":name.trim().to_ascii_lowercase(),"capabilities":value.get("native_capabilities"),"model":Value::Object(value.clone())} ]));
            if let Some(route) = model
                .metadata
                .get_mut("_home_routes")
                .and_then(Value::as_array_mut)
                .and_then(|routes| routes.first_mut())
                .and_then(|route| route.get_mut("model"))
            {
                if route.get("metadata_model_id").is_none() {
                    if let Some(canonical) = value
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|name| !name.trim().is_empty())
                    {
                        route["metadata_model_id"] = json!(canonical.trim());
                    }
                }
                route["explicit_input_modalities"] = json!(
                    value.contains_key("supportedInputModalities")
                        || value.contains_key("supported_input_modalities")
                );
                route["has_output_modalities"] = json!(
                    value.contains_key("supportedOutputModalities")
                        || value.contains_key("supported_output_modalities")
                );
                route["explicit_thinking"] = json!(value.contains_key("thinking"));
            }
            if name.eq_ignore_ascii_case("devin") {
                model.kind = "devin".into();
            }
            if !model.metadata.contains_key("metadata_model_id") {
                if let Some(canonical) = value
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.trim().is_empty())
                {
                    model
                        .metadata
                        .insert("metadata_model_id".into(), json!(canonical.trim()));
                }
            }
            if let Some(thinking) = value.get("thinking") {
                model.thinking = serde_json::from_value(thinking.clone()).ok();
            }
            for field in ["max_context_length", "metadata_model_id"] {
                if let Some(value) = value.get(field) {
                    model.metadata.insert(field.into(), value.clone());
                }
            }
            for (target, keys) in [
                ("display_name", &["display_name", "displayName"][..]),
                ("description", &["description"][..]),
            ] {
                if let Some(text) = keys.iter().find_map(|k| {
                    value
                        .get(*k)
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                }) {
                    model.metadata.insert(target.into(), json!(text));
                }
            }
            for (target, keys) in [
                (
                    "context_length",
                    &[
                        "context_length",
                        "contextLength",
                        "inputTokenLimit",
                        "max_input_tokens",
                    ][..],
                ),
                (
                    "max_completion_tokens",
                    &[
                        "max_completion_tokens",
                        "maxCompletionTokens",
                        "outputTokenLimit",
                        "max_tokens",
                    ][..],
                ),
            ] {
                if let Some(number) = keys.iter().find_map(|k| {
                    value
                        .get(*k)
                        .and_then(|v| {
                            v.as_i64()
                                .or_else(|| v.as_str().and_then(|v| v.parse().ok()))
                        })
                        .filter(|n| *n > 0)
                }) {
                    model.metadata.insert(target.into(), json!(number));
                }
            }
            if let Some(existing) = index.get(id).copied() {
                let old = &mut models[existing];
                if old.created <= 0 {
                    old.created = model.created;
                }
                if old.owned_by.is_empty() {
                    old.owned_by = model.owned_by;
                }
                if let Some(routes) = model.metadata.remove("_home_routes") {
                    old.metadata
                        .entry("_home_routes".into())
                        .or_insert_with(|| json!([]))
                        .as_array_mut()
                        .unwrap()
                        .extend(routes.as_array().unwrap().iter().cloned());
                }
                if old.thinking.is_none() {
                    old.thinking = model.thinking;
                }
                if old.kind.is_empty() {
                    old.kind = model.kind;
                }
                for (key, value) in model.metadata {
                    old.metadata.entry(key).or_insert(value);
                }
            } else {
                index.insert(id.into(), models.len());
                models.push(model);
            }
        }
    }
    if records && models.is_empty() {
        return Err("home models payload contains no models".into());
    }
    models.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(models.into_iter().map(Arc::new).collect())
}

pub(super) fn home_oauth_context(
    config: &Value,
    provider: &str,
    id: &str,
    metadata_id: &str,
    model_name: &str,
) -> Option<i64> {
    let provider_name = provider.trim().to_ascii_lowercase();
    let provider = if matches!(
        provider_name.as_str(),
        "codex-free" | "codex-plus" | "codex-team" | "codex-pro"
    ) {
        "codex"
    } else {
        &provider_name
    };
    let settings = config
        .pointer(&format!("/oauth-settings/{provider}"))?
        .as_array()?;
    let ids = [id, metadata_id, model_name];
    let mut alias_match = None;
    let mut name_match = None;
    for setting in settings {
        let name = setting
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let alias = setting
            .get("alias")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if name.is_empty() {
            continue;
        }
        let context = setting
            .get("max-context-length")
            .or_else(|| setting.get("max_context_length"))
            .and_then(Value::as_i64)
            .filter(|value| *value > 0);
        if !alias.is_empty() && id.eq_ignore_ascii_case(alias) {
            alias_match = context;
        } else if alias.is_empty()
            && ids
                .iter()
                .any(|candidate| candidate.eq_ignore_ascii_case(name))
        {
            name_match = context;
        }
    }
    alias_match.or(name_match)
}

// CLIProxyAPI internal/client/codex/models (MIT); templates remain the live catalog snapshot.
fn codex_catalog(
    state: &PublicState,
    request: &PublicRequest,
    models: &[Arc<ModelInfo>],
    home: bool,
    version: &str,
) -> Value {
    let (_, _, templates) = state.catalogs.codex_snapshot();
    let Some(default) = templates
        .iter()
        .find(|entry| {
            entry["slug"]
                .as_str()
                .is_some_and(|slug| slug.trim() == "gpt-5.5")
        })
        .or_else(|| templates.first())
    else {
        return json!({"models":null});
    };
    let config = state
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let optimize = config
        .get("client.codex.optimize-multi-agent-v2")
        .and_then(Value::as_bool)
        == Some(true);
    let patch = config
        .get("client.codex.enable-apply-patch")
        .and_then(Value::as_bool)
        == Some(true);
    let tool_search = crate::translate::claude::client_tool_search_enabled();
    let mut entries = Vec::with_capacity(models.len());
    for model in models {
        let id = model.id.trim();
        if id.is_empty() {
            continue;
        }
        let routes = if home {
            Vec::new()
        } else {
            state.coordinator.catalog_routes(id, &request.scope)
        };
        let metadata_id = model
            .metadata
            .get("metadata_model_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .or_else(|| {
                routes.iter().find_map(|(_, info)| {
                    info.metadata
                        .get("metadata_model_id")
                        .and_then(Value::as_str)
                })
            })
            .unwrap_or_else(|| id.split_once('/').map_or(id, |(_, base)| base.trim()));
        let template = templates.iter().find(|entry| {
            entry["slug"]
                .as_str()
                .is_some_and(|slug| slug.trim() == metadata_id)
        });
        let mut entry = template.unwrap_or(default).clone();
        let object = entry.as_object_mut().expect("validated Codex template");
        object.remove("cpa_capabilities");
        let mut providers: Vec<Arc<str>> = if home {
            model
                .metadata
                .get("_home_routes")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .map(|route| Arc::from(route["provider"].as_str().unwrap_or("")))
                .collect()
        } else {
            routes
                .iter()
                .map(|(provider, _)| provider.clone())
                .collect()
        };
        providers.sort();
        providers.dedup();
        let pure_codex = !providers.is_empty()
            && providers
                .iter()
                .all(|provider| provider.eq_ignore_ascii_case("codex"));
        let mut info = state.catalogs.lookup(id);
        if info.is_none() {
            info = state.catalogs.lookup(metadata_id);
        }
        let mut thinking = model
            .thinking
            .as_ref()
            .or_else(|| {
                if template.is_none() {
                    info.as_ref().and_then(|info| info.thinking.as_ref())
                } else {
                    None
                }
            })
            .cloned();
        let image = model.kind.as_ref() == "openai-image"
            || info
                .as_ref()
                .is_some_and(|info| info.kind.as_ref() == "openai-image");
        let mut modalities = entry
            .get("input_modalities")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        modalities = codex_modalities(&modalities);
        if template.is_none() {
            if let Some(value) = model
                .metadata
                .get("supportedInputModalities")
                .or_else(|| model.metadata.get("supported_input_modalities"))
                .or_else(|| {
                    info.as_ref().and_then(|info| {
                        info.metadata
                            .get("supportedInputModalities")
                            .or_else(|| info.metadata.get("supported_input_modalities"))
                    })
                })
                .and_then(Value::as_array)
            {
                let filtered = codex_modalities(value);
                if !filtered.is_empty() {
                    modalities = filtered;
                }
            }
            entry["visibility"] = json!(if image { "hide" } else { "list" });
            entry["minimal_client_version"] = json!("0.124.0");
            entry["supported_in_api"] = json!(true);
            let instructions =
                "You are Codex, a coding agent. You and the user share one workspace.";
            entry["base_instructions"] = json!(instructions);
            entry["model_messages"] = json!({"instructions_template":instructions,"instructions_variables":null,"approvals":null,"collaboration_modes":null,"auto_review":null,"permissions":null,"multi_agent":null});
            entry["display_name"] = model
                .metadata
                .get("display_name")
                .filter(|v| v.as_str().is_some_and(|v| !v.is_empty()))
                .cloned()
                .or_else(|| {
                    info.as_ref()
                        .and_then(|info| info.metadata.get("display_name"))
                        .cloned()
                })
                .unwrap_or_else(|| json!(id));
            entry["description"] = info
                .as_ref()
                .and_then(|info| info.metadata.get("description"))
                .filter(|v| v.as_str().is_some_and(|v| !v.is_empty()))
                .cloned()
                .or_else(|| model.metadata.get("description").cloned())
                .unwrap_or_else(|| json!(id));
            if let Some(plans) = model.metadata.get("available_in_plans") {
                entry["available_in_plans"] = plans.clone();
            }
        } else {
            for key in ["display_name", "description", "base_instructions"] {
                if let Some(value) = model
                    .metadata
                    .get(key)
                    .filter(|v| v.as_str().is_some_and(|v| !v.is_empty()))
                {
                    entry[key] = value.clone();
                }
            }
            let alias = !id.eq_ignore_ascii_case(metadata_id);
            let mut constrained_modalities: Option<Vec<Value>> = None;
            let mut constrained_thinking: Option<crate::registry::ThinkingSupport> = None;
            for (provider, route) in &routes {
                if (alias && !provider.eq_ignore_ascii_case("codex"))
                    || route.metadata.get("explicit_input_modalities") == Some(&Value::Bool(true))
                {
                    let values = route
                        .metadata
                        .get("supportedInputModalities")
                        .or_else(|| route.metadata.get("supported_input_modalities"))
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    if let Some(current) = &mut constrained_modalities {
                        current.retain(|value| values.contains(value));
                    } else {
                        constrained_modalities = Some(values);
                    }
                }
                if (alias && !provider.eq_ignore_ascii_case("codex"))
                    || route.metadata.get("explicit_thinking") == Some(&Value::Bool(true))
                {
                    let value = route.thinking.clone().unwrap_or_default();
                    if let Some(current) = &mut constrained_thinking {
                        current.levels.retain(|level| {
                            value
                                .levels
                                .iter()
                                .any(|other| other.trim().eq_ignore_ascii_case(level.trim()))
                        });
                    } else {
                        constrained_thinking = Some(value);
                    }
                }
            }
            if let Some(values) = constrained_modalities {
                modalities = codex_modalities(&values);
            }
            if let Some(value) = constrained_thinking {
                thinking = Some(value);
            }
        }
        entry["slug"] = json!(id);
        if image {
            entry["visibility"] = json!("hide");
            entry.as_object_mut().unwrap().remove("input_modalities");
            entry
                .as_object_mut()
                .unwrap()
                .remove("supports_image_detail_original");
        } else {
            entry["input_modalities"] = json!(modalities);
            if modalities.iter().any(|modality| modality == "image") {
                if template.is_none() {
                    entry["supports_image_detail_original"] = json!(false);
                }
            } else {
                entry
                    .as_object_mut()
                    .unwrap()
                    .remove("supports_image_detail_original");
            }
        }
        if template.is_none() || (!home && !pure_codex) {
            entry["prefer_websockets"] = json!(false);
            entry["service_tiers"] = json!([]);
            entry["apply_patch_tool_type"] = Value::Null;
            entry["tool_mode"] = json!("direct");
            entry["use_responses_lite"] = json!(false);
            entry["supports_reasoning_effort_updates"] = json!(false);
            if entry.get("supports_image_detail_original").is_some() {
                entry["supports_image_detail_original"] = json!(false);
            }
            entry["upgrade"] = Value::Null;
            entry["availability_nux"] = Value::Null;
        }
        for key in ["context_length", "max_context_length"] {
            if (template.is_none() || key == "max_context_length")
                && let Some(value) = model
                    .metadata
                    .get(key)
                    .or_else(|| info.as_ref().and_then(|info| info.metadata.get(key)))
                    .filter(|value| value.as_i64().is_some_and(|n| n > 0))
            {
                entry["context_window"] = value.clone();
                entry["max_context_window"] = value.clone();
            }
        }
        if home {
            let home_routes = model.metadata.get("_home_routes").and_then(Value::as_array);
            let context = home_routes
                .into_iter()
                .flatten()
                .filter(|route| {
                    route["provider"].as_str().is_some_and(|provider| {
                        matches!(
                            provider.to_ascii_lowercase().as_str(),
                            "codex" | "codex-free" | "codex-plus" | "codex-team" | "codex-pro"
                        )
                    })
                })
                .find_map(|route| {
                    home_oauth_context(
                        &config.value,
                        route["provider"].as_str().unwrap_or(""),
                        id,
                        metadata_id,
                        route["model"]["name"].as_str().unwrap_or(""),
                    )
                })
                .or_else(|| {
                    home_routes
                        .into_iter()
                        .flatten()
                        .filter(|route| {
                            !route["provider"].as_str().is_some_and(|provider| {
                                matches!(
                                    provider.to_ascii_lowercase().as_str(),
                                    "codex"
                                        | "codex-free"
                                        | "codex-plus"
                                        | "codex-team"
                                        | "codex-pro"
                                )
                            })
                        })
                        .find_map(|route| {
                            home_oauth_context(
                                &config.value,
                                route["provider"].as_str().unwrap_or(""),
                                id,
                                metadata_id,
                                route["model"]["name"].as_str().unwrap_or(""),
                            )
                        })
                });
            if let Some(context) = context {
                entry["context_window"] = json!(context);
                entry["max_context_window"] = json!(context);
            }
        }
        if let Some(value) = model
            .metadata
            .get("max_completion_tokens")
            .filter(|value| value.as_i64().is_some_and(|n| n > 0))
        {
            entry["max_tokens"] = value.clone();
        }
        if let Some(thinking) = thinking {
            let levels: Vec<_> = thinking
                .levels
                .iter()
                .filter_map(|level| codex_reasoning_level(level, version))
                .collect();
            let mut default = None;
            for level in &levels {
                if (default.is_none() && *level != "none") || *level == "medium" {
                    default = Some(*level);
                }
            }
            if let Some(default) = default.or_else(|| levels.first().copied()) {
                entry["default_reasoning_level"] = json!(default);
            } else {
                entry
                    .as_object_mut()
                    .unwrap()
                    .remove("default_reasoning_level");
            }
            entry["supported_reasoning_levels"] = json!(levels.iter().map(|level|json!({"effort":level,"description":match *level {"none"=>"No reasoning","minimal"=>"Fastest responses with minimal reasoning","low"=>"Fast responses with lighter reasoning","medium"=>"Balances speed and reasoning depth for everyday tasks","high"=>"Greater reasoning depth for complex problems","xhigh"=>"Extra high reasoning depth for complex problems","max"=>"Maximum available reasoning depth for complex problems",other=>other}})).collect::<Vec<_>>());
        }
        if let Some(levels) = entry
            .get("supported_reasoning_levels")
            .and_then(Value::as_array)
        {
            let filtered: Vec<_> = levels
                .iter()
                .filter_map(|level| {
                    let effort =
                        codex_reasoning_level(level["effort"].as_str().unwrap_or(""), version)?;
                    let mut level = level.clone();
                    level["effort"] = json!(effort);
                    Some(level)
                })
                .collect();
            if filtered.is_empty() {
                entry
                    .as_object_mut()
                    .unwrap()
                    .remove("default_reasoning_level");
            } else if !filtered
                .iter()
                .any(|level| level["effort"] == entry["default_reasoning_level"])
            {
                entry["default_reasoning_level"] = filtered[0]["effort"].clone();
            }
            entry["supported_reasoning_levels"] = json!(filtered);
        }
        if optimize {
            entry["multi_agent_version"] = json!("v2");
        }
        if id
            .to_ascii_lowercase()
            .split('/')
            .any(|part| part == "devin")
            || model.kind.eq_ignore_ascii_case("devin")
            || model.owned_by.eq_ignore_ascii_case("cognition")
            || providers
                .iter()
                .any(|provider| provider.eq_ignore_ascii_case("devin"))
        {
            let name = entry["display_name"].as_str().unwrap_or(id).trim();
            if !name.ends_with(" (Devin)") {
                entry["display_name"] = json!(format!(
                    "{} (Devin)",
                    if name.to_ascii_lowercase().ends_with("(devin)") {
                        name[..name.len() - 7].trim()
                    } else {
                        name
                    }
                ));
            }
        }
        let media = codex_media_model(id);
        if media {
            entry["visibility"] = json!("hide");
        }
        let supports_text = entry["input_modalities"]
            .as_array()
            .is_some_and(|values| values.iter().any(|v| v == "text"));
        if patch {
            entry["apply_patch_tool_type"] = if !media
                && (supports_text
                    || (entry["visibility"] != "hide"
                        && entry["input_modalities"]
                            .as_array()
                            .is_none_or(Vec::is_empty)))
                && state.coordinator.supports_apply_patch(&providers)
            {
                json!("freeform")
            } else {
                Value::Null
            };
        } else if media || (!supports_text && entry["visibility"] == "hide") {
            entry["apply_patch_tool_type"] = Value::Null;
        }
        if entry["supports_search_tool"] == true {
            let claude_search = providers
                .iter()
                .all(|provider| provider.eq_ignore_ascii_case("claude"))
                && !providers.is_empty()
                && tool_search
                && if home {
                    model
                        .metadata
                        .get("_home_routes")
                        .and_then(Value::as_array)
                        .is_some_and(|routes| {
                            !routes.is_empty()
                                && routes.iter().all(|route| {
                                    route.pointer("/capabilities/tool_search")
                                        == Some(&Value::Bool(true))
                                })
                        })
                } else {
                    state
                        .coordinator
                        .supports_native_tool_search(id, &request.scope)
                };
            if !(claude_search || (template.is_some() && (pure_codex || (home && !tool_search)))) {
                entry["supports_search_tool"] = json!(false);
            }
        }
        if version == "cpa" {
            let capability_routes: Vec<_> = if home {
                model
                    .metadata
                    .get("_home_routes")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .map(|route| {
                        (
                            route["provider"].as_str().unwrap_or(""),
                            route.get("capabilities"),
                        )
                    })
                    .collect()
            } else {
                routes
                    .iter()
                    .map(|(provider, model)| {
                        (provider.as_ref(), model.native_capabilities.as_ref())
                    })
                    .collect()
            };
            if let Some(supported) = codex_web_search(&capability_routes) {
                entry["cpa_capabilities"] = json!({"web_search":supported});
            }
        }
        entries.push((template.is_some(), entry));
    }
    let max_priority = templates
        .iter()
        .filter_map(|entry| entry["priority"].as_i64())
        .max()
        .unwrap_or(0);
    let mut synthesized: Vec<_> = entries
        .iter()
        .enumerate()
        .filter(|(_, (template, _))| !template)
        .map(|(index, (_, entry))| {
            (
                index,
                entry["display_name"].as_str().unwrap_or("").to_lowercase(),
                entry["slug"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect();
    synthesized.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)));
    for (rank, (index, _, _)) in synthesized.into_iter().enumerate() {
        entries[index].1["priority"] = json!(max_priority + 100 * (rank as i64 + 1));
    }
    entries.sort_by_key(|(_, entry)| entry["priority"].as_i64().unwrap_or(0));
    json!({"models":entries.into_iter().map(|(_,entry)|entry).collect::<Vec<_>>()})
}

fn codex_modalities(values: &[Value]) -> Vec<Value> {
    let mut result = Vec::with_capacity(2);
    for value in values {
        if let Some(value) = value
            .as_str()
            .map(|v| v.trim().to_ascii_lowercase())
            .filter(|v| matches!(v.as_str(), "text" | "image"))
        {
            let value = json!(value);
            if !result.contains(&value) {
                result.push(value);
            }
        }
    }
    result
}
fn codex_reasoning_level(level: &str, version: &str) -> Option<&'static str> {
    let level = level.trim();
    let version = version
        .trim()
        .trim_start_matches(['v', 'V'])
        .split(['-', '+'])
        .next()
        .unwrap_or("");
    let parsed = version
        .split('.')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::parse::<i64>)
        .collect::<Result<Vec<_>, _>>()
        .ok()
        .filter(|parts| !parts.is_empty() && parts.iter().all(|part| *part >= 0));
    let extended = parsed.is_none_or(|parts| {
        parts
            .into_iter()
            .chain(std::iter::repeat(0))
            .take(3)
            .cmp([0, 144, 0])
            != std::cmp::Ordering::Less
    });
    [
        "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra",
    ]
    .into_iter()
    .find(|candidate| {
        candidate.eq_ignore_ascii_case(level)
            && (extended || !matches!(*candidate, "max" | "ultra"))
    })
}
fn codex_media_model(id: &str) -> bool {
    matches!(
        id.split_once('/').map_or(id, |(_, base)| base).trim(),
        "grok-imagine-image-quality"
            | "gpt-image-1.5"
            | "gpt-image-2"
            | "gpt-image-2.5-flare"
            | "gpt-image-2.5-sunburst"
            | "gpt-image-2.5"
            | "gpt-image-2.6-flare"
            | "gpt-image-2.6-sunburst"
            | "gpt-image-2.6"
            | "grok-imagine-image"
            | "grok-imagine-image-2.0"
            | "grok-imagine-video"
            | "grok-imagine-video-1.5"
            | "grok-imagine-video-1.5-preview"
            | "grok-tts"
            | "grok-voice-tts-1.0"
    )
}
fn codex_web_search(routes: &[(&str, Option<&Value>)]) -> Option<bool> {
    if routes.is_empty() {
        return None;
    }
    let mut unknown = false;
    for (provider, capabilities) in routes {
        let supported = capabilities
            .and_then(|value| value.get("web_search"))
            .and_then(Value::as_bool);
        if supported == Some(false) {
            return Some(false);
        }
        match provider.trim().to_ascii_lowercase().as_str() {
            "codex" | "xai" | "claude" | "antigravity" => {
                if supported.is_none() {
                    unknown = true;
                }
            }
            "openai"
            | "openai-compatibility"
            | "gemini"
            | "aistudio"
            | "vertex"
            | "kimi"
            | "kimi-ai"
            | "kimi.ai"
            | "kimi.com"
            | "interactions"
            | "gemini-interactions" => return Some(false),
            other if other.starts_with("openai-compatible-") => return Some(false),
            _ => unknown = true,
        }
    }
    (!unknown).then_some(true)
}
