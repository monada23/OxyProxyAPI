use super::{LegacyOperation, LegacyOperations};
use crate::config::{Config, ConfigFileSnapshot, ConfigManager, ConfigSnapshot, ConfigWriteError};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    http::{HeaderMap, Method, Request, Response, StatusCode, header},
    response::IntoResponse,
    routing::any,
};
use serde_json::{Map, Value};
use std::sync::Arc;

#[derive(Clone)]
pub struct LegacyState {
    pub config: ConfigManager,
    pub operations: Arc<dyn LegacyOperations>,
    pub server_id: Option<Arc<str>>,
}

impl LegacyState {
    pub fn new(config: ConfigManager, operations: Arc<dyn LegacyOperations>) -> Self {
        Self {
            config,
            operations,
            server_id: None,
        }
    }

    pub fn with_server_id(mut self, server_id: impl Into<Arc<str>>) -> Self {
        self.server_id = Some(server_id.into());
        self
    }
}

pub fn routes(state: LegacyState) -> Router {
    Router::new()
        .route("/v0/management", any(dispatch))
        .route("/v0/management/{*path}", any(dispatch))
        .route("/v8/management", any(dispatch))
        .route("/v8/management/{*path}", any(dispatch))
        .with_state(Arc::new(state))
}

async fn dispatch(State(state): State<Arc<LegacyState>>, request: Request<Body>) -> Response<Body> {
    let path = request.uri().path().to_owned();
    if is_config_route(&path, request.method().as_str()) {
        return config_request(state, request).await;
    }
    let Some(operation) = operation_for(&path, request.method()) else {
        return (StatusCode::NOT_FOUND, "").into_response();
    };
    state.operations.execute(operation, request).await
}

fn is_config_route(path: &str, method: &str) -> bool {
    match path {
        "/v0/management/config.yaml" | "/v8/management/config.yaml" => {
            matches!(method, "GET" | "PUT")
        }
        "/v8/management/config" => matches!(method, "GET" | "PUT" | "PATCH"),
        _ => {
            path.starts_with("/v8/management/config/")
                && matches!(method, "GET" | "PUT" | "PATCH" | "DELETE")
        }
    }
}

async fn config_request(state: Arc<LegacyState>, request: Request<Body>) -> Response<Body> {
    let identity = request
        .extensions()
        .get::<super::AuthenticatedManagement>()
        .cloned();
    let authenticated = identity.is_some();
    let path = request.uri().path().to_owned();
    let is_v8 = path.starts_with("/v8/");
    let yaml_endpoint =
        path == "/v8/management/config.yaml" || path == "/v0/management/config.yaml";
    let method = request.method().clone();
    let supplied_if_match = joined_if_match(request.headers());
    let if_match_present = supplied_if_match.is_some();
    let snapshot = match read_snapshot(state.config.clone()).await {
        Ok(snapshot) => snapshot,
        Err(error) => {
            return json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "read_failed",
                Some(&error),
            );
        }
    };

    if is_v8 {
        let etag = format!("\"{}\"", snapshot.etag);
        if method != Method::GET
            && supplied_if_match
                .as_deref()
                .is_some_and(|value| !if_match(value, &snapshot.etag))
        {
            return etag_error(
                StatusCode::PRECONDITION_FAILED,
                "precondition_failed",
                &etag,
            );
        }
        if method == Method::GET {
            let layout = match Config::project_v8_layout(&snapshot.bytes, &config_key_path(&path)) {
                Ok(layout) => layout,
                Err(_) => {
                    return json_error(StatusCode::INTERNAL_SERVER_ERROR, "invalid_config", None);
                }
            };
            let (projected, server_id) = match Config::project_server_id(
                &layout,
                identity
                    .as_ref()
                    .and_then(|identity| identity.server_id.as_deref())
                    .unwrap_or(""),
            ) {
                Ok(projected) => projected,
                Err(error) => {
                    return json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "invalid_config",
                        Some(&error.to_string()),
                    );
                }
            };
            if yaml_endpoint {
                let content_type = if projected.starts_with(&[0xff, 0xfe])
                    || projected.starts_with(&[0xfe, 0xff])
                {
                    "application/yaml; charset=utf-16"
                } else {
                    "application/yaml; charset=utf-8"
                };
                return config_identity(
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, content_type)
                        .header(header::CACHE_CONTROL, "no-store")
                        .header(header::ETAG, &etag)
                        .body(Body::from(projected))
                        .expect("valid response"),
                    authenticated,
                    Some(&server_id),
                );
            }
            let value = match Config::document_value(&projected) {
                Ok(value) => value,
                Err(error) => {
                    return json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "invalid_config",
                        Some(&error.to_string()),
                    );
                }
            };
            let value = state.operations.decorate_config(redact_v8_config(value));
            let config_path = config_key_path(&path);
            let Some(result) = lookup_path(&value, &config_path).cloned() else {
                return etag_error(StatusCode::NOT_FOUND, "not_found", &etag);
            };
            let mut response = json_response(StatusCode::OK, result);
            response.headers_mut().insert(
                header::CACHE_CONTROL,
                "no-store".parse().expect("valid header"),
            );
            response
                .headers_mut()
                .insert(header::ETAG, etag.parse().expect("valid ETag"));
            return config_identity(response, authenticated, Some(&server_id));
        }

        if yaml_endpoint && method != Method::PUT {
            return method_not_allowed();
        }
        let mut body = Vec::new();
        if method != Method::DELETE {
            match to_bytes(request.into_body(), usize::MAX).await {
                Ok(bytes) => body.extend_from_slice(&bytes),
                Err(failure) => {
                    return json_error(
                        if crate::runtime::http::body_limit::is_too_large(&failure) {
                            StatusCode::PAYLOAD_TOO_LARGE
                        } else {
                            StatusCode::BAD_REQUEST
                        },
                        "invalid_body",
                        None,
                    );
                }
            }
        }
        let updated = if yaml_endpoint {
            if let Err(error) = Config::document_value(&body) {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_body",
                    Some(&error.to_string()),
                );
            }
            match Config::replace_v8_management(&snapshot.bytes, &body) {
                Ok(bytes) => replace(&state, Some(&snapshot.etag), &bytes).await,
                Err(error) => Err(ConfigWriteError::Invalid(error)),
            }
        } else {
            let config_path = config_key_path(&path);
            let update = if method == Method::DELETE {
                None
            } else {
                match serde_json::from_slice::<Value>(&body) {
                    Ok(mut value) => {
                        super::config_operations::strip_auth_indexes(&config_path, &mut value);
                        Some(value)
                    }
                    Err(_) => return json_error(StatusCode::BAD_REQUEST, "invalid_json", None),
                }
            };
            if method == Method::DELETE && config_path.is_empty() {
                return json_error(StatusCode::BAD_REQUEST, "cannot_delete_config", None);
            }
            if config_path.is_empty() && update.as_ref().is_some_and(|value| !value.is_object()) {
                return json_error(StatusCode::BAD_REQUEST, "config_must_be_object", None);
            }
            if !matches!(method, Method::PUT | Method::PATCH | Method::DELETE) {
                return method_not_allowed();
            }
            edit(
                &state,
                &snapshot,
                &config_path,
                update.as_ref(),
                method == Method::PATCH,
            )
            .await
        };
        let snapshot = match updated {
            Ok(snapshot) => snapshot,
            Err(ConfigWriteError::PreconditionFailed | ConfigWriteError::Conflict) => {
                let status = if if_match_present {
                    StatusCode::PRECONDITION_FAILED
                } else {
                    StatusCode::CONFLICT
                };
                let code = if status == StatusCode::CONFLICT {
                    "config_changed"
                } else {
                    "precondition_failed"
                };
                let current = read_snapshot(state.config.clone())
                    .await
                    .ok()
                    .map(|value| format!("\"{}\"", value.etag))
                    .unwrap_or(etag);
                return etag_error(status, code, &current);
            }
            Err(ConfigWriteError::Invalid(crate::config::ConfigError::InvalidConfig(error)))
                if method == Method::DELETE && error == "not_found" =>
            {
                return json_error(StatusCode::NOT_FOUND, "not_found", None);
            }
            Err(ConfigWriteError::Invalid(crate::config::ConfigError::InvalidConfig(error)))
                if error == "invalid_path" =>
            {
                return json_error(StatusCode::BAD_REQUEST, "invalid_path", None);
            }
            Err(ConfigWriteError::Invalid(crate::config::ConfigError::ReadOnlyField(field))) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    serde_json::json!({"error":"read_only_field","field":field}),
                );
            }
            Err(ConfigWriteError::Invalid(crate::config::ConfigError::InvalidRuntime(error))) => {
                return json_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "invalid_config",
                    Some(&error),
                );
            }
            Err(ConfigWriteError::Invalid(error)) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_config",
                    Some(&error.to_string()),
                );
            }
            Err(ConfigWriteError::Io(error)) => {
                return json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "write_failed",
                    Some(&error.to_string()),
                );
            }
        };
        let etag = format!("\"{}\"", snapshot.etag);
        let server_id = snapshot
            .config
            .get("server.server-id")
            .and_then(Value::as_str)
            .and_then(|id| uuid::Uuid::parse_str(id.trim()).ok())
            .filter(|id| !id.is_nil())
            .map(|id| id.to_string())
            .unwrap_or_default();
        let mut response = json_response(
            StatusCode::OK,
            serde_json::json!({"status":"ok","config-version":8,"server-id":server_id}),
        );
        response
            .headers_mut()
            .insert(header::ETAG, etag.parse().expect("valid ETag"));
        return config_identity(response, authenticated, Some(&server_id));
    }

    match (method, path.as_str()) {
        (Method::GET, "/v0/management/config.yaml") => {
            let content_type = if snapshot.bytes.starts_with(&[0xff, 0xfe])
                || snapshot.bytes.starts_with(&[0xfe, 0xff])
            {
                "application/yaml; charset=utf-16"
            } else {
                "application/yaml; charset=utf-8"
            };
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, content_type)
                .header(header::CACHE_CONTROL, "no-store")
                .header("x-content-type-options", "nosniff")
                .body(Body::from(snapshot.bytes.to_vec()))
                .expect("valid response")
        }
        (Method::PUT, "/v0/management/config.yaml") => {
            let bytes = match to_bytes(request.into_body(), usize::MAX).await {
                Ok(bytes) => bytes,
                Err(_) => {
                    return json_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_yaml",
                        Some("cannot read request body"),
                    );
                }
            };
            let bytes = match Config::parse_yaml(&bytes).and_then(|config| {
                match config.get("server.server-id").and_then(Value::as_str) {
                    Some(id) if !id.trim().is_empty() => {
                        Config::project_server_id(&bytes, "").map(|(bytes, _)| bytes)
                    }
                    _ => Config::ensure_management_server_id(&bytes),
                }
            }) {
                Ok(bytes) => bytes,
                Err(error) => {
                    return json_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_yaml",
                        Some(&error.to_string()),
                    );
                }
            };
            match replace(&state, None, &bytes).await {
                Ok(_) => {}
                Err(ConfigWriteError::Invalid(error)) => {
                    return json_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "invalid_config",
                        Some(&error.to_string()),
                    );
                }
                Err(ConfigWriteError::Conflict | ConfigWriteError::PreconditionFailed) => {
                    return json_error(StatusCode::CONFLICT, "config_changed", None);
                }
                Err(ConfigWriteError::Io(error)) => {
                    return json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "write_failed",
                        Some(&error.to_string()),
                    );
                }
            };
            json_response(
                StatusCode::OK,
                serde_json::json!({"ok":true,"changed":["config"]}),
            )
        }
        _ => method_not_allowed(),
    }
}

fn config_identity(
    mut response: Response<Body>,
    authenticated: bool,
    server_id: Option<&str>,
) -> Response<Body> {
    if authenticated && let Some(server_id) = server_id {
        response
            .extensions_mut()
            .insert(super::ConfigServerIdentity(server_id.into()));
    }
    response
}

async fn read_snapshot(manager: ConfigManager) -> Result<ConfigFileSnapshot, String> {
    tokio::task::spawn_blocking(move || manager.file_snapshot())
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())
}

async fn replace(
    state: &LegacyState,
    expected: Option<&str>,
    bytes: &[u8],
) -> Result<ConfigSnapshot, ConfigWriteError> {
    state
        .operations
        .commit_config(expected.map(str::to_owned), bytes.to_vec())
        .await
}

async fn edit(
    state: &LegacyState,
    snapshot: &ConfigFileSnapshot,
    path: &[String],
    value: Option<&Value>,
    merge: bool,
) -> Result<ConfigSnapshot, ConfigWriteError> {
    let expected = snapshot.etag.clone();
    let original = snapshot.bytes.clone();
    let path = path.to_vec();
    let value = value.cloned();
    let bytes = tokio::task::spawn_blocking(move || {
        Config::edit_v8_management(&original, &path, value.as_ref(), merge)
    })
    .await
    .map_err(|error| ConfigWriteError::Io(std::io::Error::other(error.to_string())))??;
    state.operations.commit_config(Some(expected), bytes).await
}

fn config_key_path(path: &str) -> Vec<String> {
    let suffix = path
        .strip_prefix("/v8/management/config/")
        .unwrap_or("")
        .trim_matches('/');
    if suffix.is_empty() {
        return Vec::new();
    }
    suffix.split('/').map(percent_decode).collect()
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let (Some(high), Some(low)) = (hex(bytes[index + 1]), hex(bytes[index + 2])) {
                output.push(high * 16 + low);
                index += 3;
                continue;
            }
        }
        output.push(bytes[index]);
        index += 1;
    }
    String::from_utf8(output).unwrap_or_else(|_| value.to_owned())
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn lookup_path<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter()
        .try_fold(value, |current, key| current.as_object()?.get(key))
}

fn redact_v8_config(mut value: Value) -> Value {
    super::config_operations::strip_auth_indexes(&[], &mut value);
    for servers_path in [
        "/codex/live-media-relay/ice-servers",
        "/oauth/providers/codex/live-media-relay/ice-servers",
    ] {
        if let Some(servers) = value
            .pointer_mut(servers_path)
            .and_then(Value::as_array_mut)
        {
            for server in servers {
                if let Some(server) = server.as_object_mut() {
                    server.remove("username");
                    server.remove("credential");
                }
            }
        }
    }
    value
}

fn joined_if_match(headers: &HeaderMap) -> Option<String> {
    let tags = headers
        .get_all(header::IF_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .collect::<Vec<_>>();
    (!tags.is_empty()).then(|| tags.join(","))
}

fn if_match(header: &str, current: &str) -> bool {
    if header.trim() == "*" {
        return true;
    }
    let mut quoted = false;
    let mut start = 0;
    for (index, byte) in header.bytes().enumerate() {
        if byte == b'"' {
            quoted = !quoted;
        }
        if byte == b',' && !quoted {
            if valid_tag(&header[start..index], current) {
                return true;
            }
            start = index + 1;
        }
    }
    valid_tag(&header[start..], current)
}

fn valid_tag(tag: &str, current: &str) -> bool {
    let tag = tag.trim();
    tag.len() >= 2
        && tag.starts_with('"')
        && tag.ends_with('"')
        && !tag[1..tag.len() - 1].contains('"')
        && &tag[1..tag.len() - 1] == current
}

fn json_response(status: StatusCode, value: Value) -> Response<Body> {
    let body = serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
        .body(Body::from(body))
        .expect("valid response")
}

fn json_error(status: StatusCode, code: &str, message: Option<&str>) -> Response<Body> {
    let mut error = Map::new();
    error.insert("error".into(), Value::String(code.into()));
    if let Some(message) = message {
        error.insert("message".into(), Value::String(message.to_owned()));
    }
    json_response(status, Value::Object(error))
}

fn etag_error(status: StatusCode, code: &str, etag: &str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::ETAG, etag)
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
        .body(Body::from(serde_json::json!({"error":code}).to_string()))
        .expect("valid response")
}

fn method_not_allowed() -> Response<Body> {
    (StatusCode::METHOD_NOT_ALLOWED, "").into_response()
}

fn operation_for(path: &str, method: &Method) -> Option<LegacyOperation> {
    use LegacyOperation::*;
    if path.starts_with("/v8/management") {
        return operation_v8(path, method);
    }
    let v0 = path.strip_prefix("/v0/management")?;
    let v0 = if v0.is_empty() { "/" } else { v0 };
    Some(match (v0, method) {
        ("/oauth-callback", &Method::GET) => GetOAuthCallback,
        ("/oauth-callback", &Method::POST) => PostOAuthCallback,
        ("/latest-version", &Method::GET) => GetLatestVersion,
        ("/config", &Method::GET) => GetConfig,
        ("/plugins", &Method::GET) => ListPlugins,
        ("/plugin-store", &Method::GET) => ListPluginStore,
        ("/debug", &Method::GET) => GetDebug,
        ("/debug", &Method::PUT | &Method::PATCH) => PutDebug,
        ("/logging-to-file", &Method::GET) => GetLoggingToFile,
        ("/logging-to-file", &Method::PUT | &Method::PATCH) => PutLoggingToFile,
        ("/logs-max-total-size-mb", &Method::GET) => GetLogsMaxTotalSizeMB,
        ("/logs-max-total-size-mb", &Method::PUT | &Method::PATCH) => PutLogsMaxTotalSizeMB,
        ("/error-logs-max-files", &Method::GET) => GetErrorLogsMaxFiles,
        ("/error-logs-max-files", &Method::PUT | &Method::PATCH) => PutErrorLogsMaxFiles,
        ("/usage-statistics-enabled", &Method::GET) => GetUsageStatisticsEnabled,
        ("/usage-statistics-enabled", &Method::PUT | &Method::PATCH) => PutUsageStatisticsEnabled,
        ("/proxy-url", &Method::GET) => GetProxyURL,
        ("/proxy-url", &Method::PUT | &Method::PATCH) => PutProxyURL,
        ("/proxy-url", &Method::DELETE) => DeleteProxyURL,
        ("/api-call", &Method::POST) => APICall,
        ("/quota-exceeded/switch-project", &Method::GET) => GetSwitchProject,
        ("/quota-exceeded/switch-project", &Method::PUT | &Method::PATCH) => PutSwitchProject,
        ("/quota-exceeded/switch-preview-model", &Method::GET) => GetSwitchPreviewModel,
        ("/quota-exceeded/switch-preview-model", &Method::PUT | &Method::PATCH) => {
            PutSwitchPreviewModel
        }
        ("/reset-quota", &Method::POST) => ResetQuota,
        ("/quota/providers", &Method::GET) => GetQuotaProviders,
        ("/quota/fetch", &Method::POST) => FetchCredentialQuota,
        ("/quota/reset", &Method::POST) => ResetCredentialQuota,
        ("/api-keys", &Method::GET) => GetAPIKeys,
        ("/api-keys", &Method::PUT) => PutAPIKeys,
        ("/api-keys", &Method::PATCH) => PatchAPIKeys,
        ("/api-keys", &Method::DELETE) => DeleteAPIKeys,
        ("/api-key-usage", &Method::GET) => GetAPIKeyUsage,
        ("/usage-queue", &Method::GET) => GetUsageQueue,
        ("/gemini-api-key", &Method::GET) => GetGeminiKeys,
        ("/gemini-api-key", &Method::PUT) => PutGeminiKeys,
        ("/gemini-api-key", &Method::PATCH) => PatchGeminiKey,
        ("/gemini-api-key", &Method::DELETE) => DeleteGeminiKey,
        ("/interactions-api-key", &Method::GET) => GetInteractionsKeys,
        ("/interactions-api-key", &Method::PUT) => PutInteractionsKeys,
        ("/interactions-api-key", &Method::PATCH) => PatchInteractionsKey,
        ("/interactions-api-key", &Method::DELETE) => DeleteInteractionsKey,
        ("/logs", &Method::GET) => GetLogs,
        ("/logs", &Method::DELETE) => DeleteLogs,
        ("/request-error-logs", &Method::GET) => GetRequestErrorLogs,
        ("/request-log", &Method::GET) => GetRequestLog,
        ("/request-log", &Method::PUT | &Method::PATCH) => PutRequestLog,
        ("/ws-auth", &Method::GET) => GetWebsocketAuth,
        ("/ws-auth", &Method::PUT | &Method::PATCH) => PutWebsocketAuth,
        ("/request-retry", &Method::GET) => GetRequestRetry,
        ("/request-retry", &Method::PUT | &Method::PATCH) => PutRequestRetry,
        ("/max-retry-credentials", &Method::GET) => GetMaxRetryCredentials,
        ("/max-retry-credentials", &Method::PUT | &Method::PATCH) => PutMaxRetryCredentials,
        ("/max-retry-interval", &Method::GET) => GetMaxRetryInterval,
        ("/max-retry-interval", &Method::PUT | &Method::PATCH) => PutMaxRetryInterval,
        ("/force-model-prefix", &Method::GET) => GetForceModelPrefix,
        ("/force-model-prefix", &Method::PUT | &Method::PATCH) => PutForceModelPrefix,
        ("/routing/strategy", &Method::GET) => GetRoutingStrategy,
        ("/routing/strategy", &Method::PUT | &Method::PATCH) => PutRoutingStrategy,
        ("/claude-api-key", &Method::GET) => GetClaudeKeys,
        ("/claude-api-key", &Method::PUT) => PutClaudeKeys,
        ("/claude-api-key", &Method::PATCH) => PatchClaudeKey,
        ("/claude-api-key", &Method::DELETE) => DeleteClaudeKey,
        ("/codex-api-key", &Method::GET) => GetCodexKeys,
        ("/codex-api-key", &Method::PUT) => PutCodexKeys,
        ("/codex-api-key", &Method::PATCH) => PatchCodexKey,
        ("/codex-api-key", &Method::DELETE) => DeleteCodexKey,
        ("/xai-api-key", &Method::GET) => GetXAIKeys,
        ("/xai-api-key", &Method::PUT) => PutXAIKeys,
        ("/xai-api-key", &Method::PATCH) => PatchXAIKey,
        ("/xai-api-key", &Method::DELETE) => DeleteXAIKey,
        ("/meta-api-key", &Method::GET) => GetMetaKeys,
        ("/meta-api-key", &Method::PUT) => PutMetaKeys,
        ("/meta-api-key", &Method::PATCH) => PatchMetaKey,
        ("/meta-api-key", &Method::DELETE) => DeleteMetaKey,
        ("/openai-compatibility", &Method::GET) => GetOpenAICompat,
        ("/openai-compatibility", &Method::PUT) => PutOpenAICompat,
        ("/openai-compatibility", &Method::PATCH) => PatchOpenAICompat,
        ("/openai-compatibility", &Method::DELETE) => DeleteOpenAICompat,
        ("/vertex-api-key", &Method::GET) => GetVertexCompatKeys,
        ("/vertex-api-key", &Method::PUT) => PutVertexCompatKeys,
        ("/vertex-api-key", &Method::PATCH) => PatchVertexCompatKey,
        ("/vertex-api-key", &Method::DELETE) => DeleteVertexCompatKey,
        ("/oauth-excluded-models", &Method::GET) => GetOAuthExcludedModels,
        ("/oauth-excluded-models", &Method::PUT) => PutOAuthExcludedModels,
        ("/oauth-excluded-models", &Method::PATCH) => PatchOAuthExcludedModels,
        ("/oauth-excluded-models", &Method::DELETE) => DeleteOAuthExcludedModels,
        ("/oauth-model-alias", &Method::GET) => GetOAuthModelAlias,
        ("/oauth-model-alias", &Method::PUT) => PutOAuthModelAlias,
        ("/oauth-model-alias", &Method::PATCH) => PatchOAuthModelAlias,
        ("/oauth-model-alias", &Method::DELETE) => DeleteOAuthModelAlias,
        ("/oauth-request-scoped-errors", &Method::GET) => GetOAuthRequestScopedErrors,
        ("/oauth-request-scoped-errors", &Method::PUT) => PutOAuthRequestScopedErrors,
        ("/oauth-request-scoped-errors", &Method::PATCH) => PatchOAuthRequestScopedErrors,
        ("/oauth-request-scoped-errors", &Method::DELETE) => DeleteOAuthRequestScopedErrors,
        ("/auth-files", &Method::GET) => ListAuthFiles,
        ("/auth-files/models", &Method::GET) => GetAuthFileModels,
        ("/auth-files/download", &Method::GET) => DownloadAuthFile,
        ("/auth-files", &Method::POST) => UploadAuthFile,
        ("/auth-files", &Method::DELETE) => DeleteAuthFile,
        ("/auth-files/status", &Method::PATCH) => PatchAuthFileStatus,
        ("/auth-files/fields", &Method::PATCH) => PatchAuthFileFields,
        ("/auth-files/refresh", &Method::POST) => RefreshAuthFiles,
        ("/vertex/import", &Method::POST) => ImportVertexCredential,
        ("/anthropic-auth-url", &Method::GET) => RequestAnthropicToken,
        ("/codex-auth-url", &Method::GET) => RequestCodexToken,
        ("/antigravity-auth-url", &Method::GET) => RequestAntigravityToken,
        ("/kimi-auth-url", &Method::GET) => RequestKimiToken,
        ("/kimi-ai-auth-url", &Method::GET) => RequestKimiAIToken,
        ("/xai-auth-url", &Method::GET) => RequestXAIToken,
        ("/devin-auth-url", &Method::GET) => RequestDevinToken,
        ("/meta-auth-url", &Method::GET) => RequestMetaToken,
        ("/get-auth-status", &Method::GET) => GetAuthStatus,
        ("/oauth-session", &Method::DELETE) => CancelAuthSession,
        _ => {
            if let Some(id) = v0.strip_prefix("/plugins/") {
                let (id, action) = id.split_once('/').unwrap_or((id, ""));
                if id.is_empty() {
                    return None;
                }
                if action == "enabled" && method == Method::PATCH {
                    PatchPluginEnabled
                } else if action == "config" && method == Method::GET {
                    GetPluginConfig
                } else if action == "config" && method == Method::PUT {
                    PutPluginConfig
                } else if action == "config" && method == Method::PATCH {
                    PatchPluginConfig
                } else if action == "quota" && method == Method::GET {
                    GetPluginQuota
                } else if action == "quota" && method == Method::POST {
                    FetchPluginQuota
                } else if (action == "quota" && method == Method::DELETE)
                    || (action == "quota/reset" && method == Method::POST)
                {
                    ResetPluginQuota
                } else if action.is_empty() && !v0.ends_with('/') && method == Method::DELETE {
                    DeletePlugin
                } else {
                    return None;
                }
            } else if v0
                .strip_prefix("/plugin-store/")
                .and_then(|id| id.strip_suffix("/install"))
                .is_some_and(|id| !id.is_empty() && !id.contains('/'))
                && method == Method::POST
            {
                InstallPluginFromStore
            } else if v0
                .strip_prefix("/request-error-logs/")
                .is_some_and(|name| !name.is_empty() && !name.contains('/'))
                && method == Method::GET
            {
                DownloadRequestErrorLog
            } else if v0
                .strip_prefix("/request-log-by-id/")
                .is_some_and(|id| !id.is_empty() && !id.contains('/'))
                && method == Method::GET
            {
                GetRequestLogByID
            } else if v0
                .strip_prefix("/model-definitions/")
                .is_some_and(|channel| !channel.is_empty() && !channel.contains('/'))
                && method == Method::GET
            {
                GetStaticModelDefinitions
            } else {
                return None;
            }
        }
    })
}

fn operation_v8(path: &str, method: &Method) -> Option<LegacyOperation> {
    use LegacyOperation::*;
    let rest = path.strip_prefix("/v8/management")?;
    Some(match (rest, method) {
        ("/oauth/callback", &Method::GET) => GetOAuthCallbackV8,
        ("/oauth/callback", &Method::POST) => PostOAuthCallbackV8,
        ("/server/server-id", &Method::GET) => GetServerID,
        ("/server/latest-version", &Method::GET) => GetLatestVersion,
        ("/requests/api-call", &Method::POST) => APICall,
        ("/routing/cooldown/reset", &Method::POST) => ResetQuota,
        ("/routing/session-affinity", &Method::DELETE) => DeleteSessionAffinity,
        ("/routing/model-definitions/refresh", &Method::POST)
        | ("/models/refresh", &Method::POST) => RefreshModelDefinitions,
        ("/observability/logs", &Method::GET) => GetLogs,
        ("/observability/logs", &Method::DELETE) => DeleteLogs,
        ("/observability/logs/errors", &Method::GET) => GetRequestErrorLogs,
        ("/observability/usage/api-keys", &Method::GET) => GetAPIKeyUsage,
        ("/observability/usage/queue", &Method::GET) => GetUsageQueue,
        ("/observability/requests/in-flight", &Method::GET) => GetInFlightRequests,
        ("/credentials", &Method::GET) => ListAuthFiles,
        ("/credentials", &Method::POST) => UploadAuthFileV8,
        ("/credentials", &Method::DELETE) => DeleteAuthFileV8,
        ("/credentials/models", &Method::GET) => GetAuthFileModels,
        ("/credentials/download", &Method::GET) => DownloadAuthFile,
        ("/credentials/status", &Method::PATCH) => PatchAuthFileStatus,
        ("/credentials/fields", &Method::PATCH) => PatchAuthFileFields,
        ("/credentials/refresh", &Method::POST) => RefreshAuthFiles,
        ("/credentials/verify", &Method::POST) => VerifyAuthFileV8,
        ("/oauth/import", &Method::POST) => ImportOAuthV8,
        ("/oauth/auth-url", &Method::GET | &Method::POST) => StartOAuthV8,
        ("/oauth/siwc/bind", &Method::POST) => StartSIWCBind,
        ("/oauth/siwc/status", &Method::GET) | ("/credentials/siwc/status", &Method::GET) => {
            GetSIWCStatus
        }
        ("/oauth/status", &Method::GET) => GetAuthStatus,
        ("/oauth/session", &Method::DELETE) => CancelAuthSession,
        ("/plugins", &Method::GET) => ListPlugins,
        ("/plugins/store", &Method::GET) => ListPluginStore,
        _ => {
            if rest
                .strip_prefix("/observability/logs/errors/")
                .is_some_and(|name| !name.is_empty() && !name.contains('/'))
                && method == &Method::GET
            {
                DownloadRequestErrorLog
            } else if rest
                .strip_prefix("/observability/logs/requests/")
                .is_some_and(|id| !id.is_empty() && !id.contains('/'))
                && method == &Method::GET
            {
                GetRequestLogByID
            } else if rest
                .strip_prefix("/routing/model-definitions/")
                .is_some_and(|channel| !channel.is_empty() && !channel.contains('/'))
                && method == &Method::GET
            {
                GetStaticModelDefinitions
            } else if rest
                .strip_prefix("/plugins/store/")
                .and_then(|id| id.strip_suffix("/install"))
                .is_some_and(|id| !id.is_empty() && !id.contains('/'))
                && method == &Method::POST
            {
                InstallPluginFromStore
            } else if rest
                .strip_prefix("/plugins/")
                .and_then(|id| id.strip_suffix("/quota"))
                .is_some_and(|id| !id.is_empty() && !id.contains('/'))
                && method == &Method::GET
            {
                GetPluginQuota
            } else if rest
                .strip_prefix("/plugins/")
                .and_then(|id| id.strip_suffix("/quota"))
                .is_some_and(|id| !id.is_empty() && !id.contains('/'))
                && method == &Method::POST
            {
                FetchPluginQuota
            } else if rest
                .strip_prefix("/plugins/")
                .and_then(|id| id.strip_suffix("/quota"))
                .is_some_and(|id| !id.is_empty() && !id.contains('/'))
                && method == &Method::DELETE
            {
                ResetPluginQuota
            } else if rest
                .strip_prefix("/plugins/")
                .is_some_and(|id| !id.is_empty() && !id.contains('/'))
                && method == &Method::DELETE
            {
                DeletePlugin
            } else {
                return None;
            }
        }
    })
}

pub(super) fn is_builtin_route(path: &str, method: &str) -> bool {
    is_config_route(path, method)
        || Method::from_bytes(method.as_bytes())
            .ok()
            .is_some_and(|method| operation_for(path, &method).is_some())
}
