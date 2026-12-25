use crate::{
    core::ScopeSnapshot,
    registry::ModelInfo,
    runtime::assembly::Application,
    transport::{ConnectionPool, ProxyConfig, TransportProfile, TransportRequest},
};
use axum::body::Body;
use bytes::Bytes;
use futures_util::StreamExt;
use http::{
    HeaderMap, HeaderValue, Method, Request, Response, StatusCode,
    header::{self, CONTENT_DISPOSITION},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

const RELEASE_URL: &str = "https://api.github.com/repos/router-for-me/CLIProxyAPI/releases/latest";
const MAX_CATALOG_BYTES: usize = 8 << 20;

pub struct ReadOperations {
    application: Arc<Application>,
}

impl ReadOperations {
    pub fn new(application: Arc<Application>) -> Self {
        Self { application }
    }

    pub async fn handle(
        &self,
        operation: super::LegacyOperation,
        request: Request<Body>,
    ) -> Result<Response<Body>, Request<Body>> {
        use super::LegacyOperation::*;
        if !matches!(
            operation,
            GetLogs
                | DeleteLogs
                | GetRequestErrorLogs
                | DownloadRequestErrorLog
                | GetRequestLogByID
                | GetLatestVersion
                | GetStaticModelDefinitions
                | RefreshModelDefinitions
                | GetInFlightRequests
                | DeleteSessionAffinity
        ) {
            return Err(request);
        }
        if self.application.home.is_some() {
            return Ok(json_response(
                StatusCode::NOT_FOUND,
                json!({"error":"not found"}),
            ));
        }

        match operation {
            GetLogs => Ok(self.get_logs(&request)),
            DeleteLogs => Ok(self.delete_logs()),
            GetRequestErrorLogs => Ok(self.get_request_error_logs()),
            DownloadRequestErrorLog => {
                let name = path_parameter(request.uri().path(), "request-error-logs")
                    .or_else(|| path_parameter(request.uri().path(), "errors"))
                    .or_else(|| query_value(&request, "name"))
                    .unwrap_or_default();
                Ok(self.download(request, self.reader().error_log(&name)).await)
            }
            GetRequestLogByID => {
                let id = trimmed_path_parameter(request.uri().path(), "request-log-by-id")
                    .or_else(|| trimmed_path_parameter(request.uri().path(), "requests"))
                    .or_else(|| query_value(&request, "id"))
                    .unwrap_or_default();
                Ok(self.download(request, self.reader().request_log(&id)).await)
            }
            GetLatestVersion => Ok(self.latest_version(RELEASE_URL).await),
            GetStaticModelDefinitions => {
                let channel = trimmed_path_parameter(request.uri().path(), "model-definitions")
                    .or_else(|| query_value(&request, "channel"))
                    .unwrap_or_default()
                    .trim()
                    .to_owned();
                let v8 = request.uri().path().starts_with("/v8/");
                Ok(self.static_model_definitions(channel, v8).await)
            }
            RefreshModelDefinitions => Ok(self.refresh_model_definitions().await),
            GetInFlightRequests => Ok(self.in_flight_requests()),
            DeleteSessionAffinity => Ok(self.delete_session_affinity(&request)),
            _ => Err(request),
        }
    }

    fn reader(&self) -> crate::logging::LogReader {
        let config = self
            .application
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner());
        self.application
            .logger
            .reader(config.value["logging-to-file"].as_bool() == Some(true))
    }

    fn get_logs(&self, request: &Request<Body>) -> Response<Body> {
        let query = query_values(request);
        match self.reader().read(
            query.get("after").map_or("", String::as_str),
            query.get("limit").map_or("", String::as_str),
            query.get("cursor").map_or("", String::as_str),
        ) {
            Ok(read) => json_response(StatusCode::OK, serde_json::to_value(read).unwrap()),
            Err(error) => json_response(
                StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                json!({"error":error.message}),
            ),
        }
    }

    fn delete_logs(&self) -> Response<Body> {
        match self.reader().delete_app_logs() {
            Ok(removed) => json_response(
                StatusCode::OK,
                json!({"success":true,"message":"Logs cleared successfully","removed":removed}),
            ),
            Err(error) => json_response(
                StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                json!({"error":error.message}),
            ),
        }
    }

    fn get_request_error_logs(&self) -> Response<Body> {
        match self.reader().error_logs() {
            Ok(files) => json_response(StatusCode::OK, json!({"files":files})),
            Err(error) => json_response(
                StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                json!({"error":error.message}),
            ),
        }
    }

    async fn download(
        &self,
        request: Request<Body>,
        path: Result<PathBuf, crate::logging::LogReadError>,
    ) -> Response<Body> {
        let path = match path {
            Ok(path) => path,
            Err(error) => {
                return json_response(
                    StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                    json!({"error":error.message}),
                );
            }
        };
        let filename = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        let mut response = crate::http::common::serve_file(request, &path).await;
        if let Ok(value) = content_disposition(filename) {
            response.headers_mut().insert(CONTENT_DISPOSITION, value);
        }
        response
    }

    async fn latest_version(&self, endpoint: &str) -> Response<Body> {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        headers.insert(header::USER_AGENT, HeaderValue::from_static("CLIProxyAPI"));
        if let Some(token) = self.github_token() {
            if let Ok(value) = HeaderValue::from_str(&format!("Bearer {token}")) {
                headers.insert(header::AUTHORIZATION, value);
            }
        }
        let mut url = match url::Url::parse(endpoint) {
            Ok(url) => url,
            Err(error) => {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"error":"request_create_failed","message":error.to_string()}),
                );
            }
        };
        let initial_host = url.host_str().unwrap_or_default().to_owned();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let response = async {
            for redirects in 0..10 {
                let response = self
                    .application
                    .transport
                    .send(TransportRequest {
                        method: Method::GET,
                        uri: url
                            .as_str()
                            .parse()
                            .map_err(|error: http::uri::InvalidUri| error.to_string())?,
                        headers: headers.clone(),
                        ordered_headers: Vec::new(),
                        body: Bytes::new(),
                        profile: TransportProfile::Standard,
                        proxy: self.proxy_config(),
                        tls: None,
                        pool: ConnectionPool::Shared,
                        timeout: Some(
                            deadline.saturating_duration_since(tokio::time::Instant::now()),
                        ),
                    })
                    .await
                    .map_err(|error| error.to_string())?;
                if !matches!(response.status.as_u16(), 301 | 302 | 303 | 307 | 308) {
                    return Ok(response);
                }
                let Some(location) = response.headers.get(header::LOCATION) else {
                    return Ok(response);
                };
                let location = location.to_str().map_err(|error| error.to_string())?;
                if location.is_empty() {
                    return Ok(response);
                }
                if redirects == 9 {
                    return Err("stopped after 10 redirects".to_owned());
                }
                let next = url.join(location).map_err(|error| error.to_string())?;
                if !matches!(next.scheme(), "http" | "https") {
                    return Err("unsupported redirect scheme".to_owned());
                }
                let host = next.host_str().unwrap_or_default();
                if host != initial_host
                    && !(host
                        .strip_suffix(&initial_host)
                        .is_some_and(|prefix| prefix.ends_with('.'))
                        && host.parse::<std::net::IpAddr>().is_err())
                {
                    headers.remove(header::AUTHORIZATION);
                }
                headers.remove(header::REFERER);
                if url.scheme() != "https" || next.scheme() != "http" {
                    let mut referer = url.clone();
                    let _ = referer.set_username("");
                    let _ = referer.set_password(None);
                    referer.set_fragment(None);
                    if let Ok(value) = HeaderValue::from_str(referer.as_str()) {
                        headers.insert(header::REFERER, value);
                    }
                }
                url = next;
            }
            unreachable!()
        };
        let response = match tokio::time::timeout_at(deadline, response).await {
            Ok(Ok(response)) => response,
            result => {
                let message = match result {
                    Ok(Err(error)) => error,
                    Err(error) => error.to_string(),
                    Ok(Ok(_)) => unreachable!(),
                };
                return json_response(
                    StatusCode::BAD_GATEWAY,
                    json!({"error":"request_failed","message":message}),
                );
            }
        };
        if response.status != StatusCode::OK {
            let body = read_prefix(response.body, 1024).await;
            return json_response(
                StatusCode::BAD_GATEWAY,
                json!({
                    "error":"unexpected_status",
                    "message":format!("status {}: {}", response.status.as_u16(), String::from_utf8_lossy(&body).trim())
                }),
            );
        }
        let bytes = match axum::body::to_bytes(response.body, MAX_CATALOG_BYTES).await {
            Ok(bytes) => bytes,
            Err(error) => {
                return json_response(
                    StatusCode::BAD_GATEWAY,
                    json!({"error":"decode_failed","message":error.to_string()}),
                );
            }
        };
        let info: ReleaseInfo = match serde_json::from_slice(&bytes) {
            Ok(info) => info,
            Err(error) => {
                return json_response(
                    StatusCode::BAD_GATEWAY,
                    json!({"error":"decode_failed","message":error.to_string()}),
                );
            }
        };
        let version = if info.tag_name.trim().is_empty() {
            info.name.trim()
        } else {
            info.tag_name.trim()
        };
        if version.is_empty() {
            return json_response(
                StatusCode::BAD_GATEWAY,
                json!({"error":"invalid_response","message":"missing release version"}),
            );
        }

        json_response(StatusCode::OK, json!({"latest-version":version}))
    }

    fn github_token(&self) -> Option<String> {
        let config = self
            .application
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner());
        config.value["github-token"]
            .as_str()
            .or_else(|| config.value["server"]["github-token"].as_str())
            .map(str::trim)
            .filter(|token| !token.is_empty())
            .map(str::to_owned)
            .or_else(|| {
                ["GITHUB_TOKEN", "github_token"]
                    .into_iter()
                    .filter_map(|name| std::env::var(name).ok())
                    .map(|token| token.trim().to_owned())
                    .find(|token| !token.is_empty())
            })
            .or_else(|| {
                let git_url = std::env::var("GITSTORE_GIT_URL").unwrap_or_default();
                git_url
                    .to_lowercase()
                    .contains("github.com")
                    .then(|| std::env::var("GITSTORE_GIT_TOKEN").ok())
                    .flatten()
                    .map(|token| token.trim().to_owned())
                    .filter(|token| !token.is_empty())
            })
    }

    fn proxy_config(&self) -> ProxyConfig {
        let config = self
            .application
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
    }

    async fn static_model_definitions(&self, channel: String, v8: bool) -> Response<Body> {
        if channel.is_empty() {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({"error":"channel is required"}),
            );
        }
        let normalized = channel.to_lowercase();
        let mut models: Vec<ModelInfo> = self
            .application
            .catalogs
            .models(&normalized)
            .iter()
            .map(|model| (**model).clone())
            .collect();
        let mut from_static = !models.is_empty();
        if models.is_empty()
            && let Some(plugin_models) = self.application.static_models_for_provider(&channel).await
        {
            models = plugin_models;
            from_static = !models.is_empty();
        }
        if models.is_empty() {
            let available = self.application.registry.available(
                &ScopeSnapshot {
                    providers: Some(Arc::new(HashSet::from([Arc::from(normalized.as_str())]))),
                    credentials: None,
                },
                std::time::Instant::now(),
            );
            let mut providers = BTreeSet::new();
            for credential in self.application.scheduler.credentials() {
                if !credential.disabled
                    && credential.status.as_ref() != "disabled"
                    && credential.provider.eq_ignore_ascii_case(&channel)
                {
                    providers.extend(credential.models.iter().cloned());
                }
            }
            models = available
                .into_iter()
                .filter(|model| providers.contains(&model.id))
                .map(|model| (*model).clone())
                .collect();
            models.sort_by(|left, right| left.id.cmp(&right.id));
        }
        if models.is_empty() {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({"error":"unknown channel","channel":channel}),
            );
        }
        if from_static && v8 && matches!(normalized.as_str(), "copilot" | "devin") {
            let prefix = format!("{normalized}/");
            for model in &mut models {
                if !model.id.is_empty() && !model.id.starts_with(&prefix) {
                    model.id = Arc::from(format!("{prefix}{}", model.id));
                }
            }
        }
        json_response(
            StatusCode::OK,
            json!({"channel":normalized,"models":models}),
        )
    }

    async fn refresh_model_definitions(&self) -> Response<Body> {
        let (result, error) = self
            .application
            .refresh_model_catalogs(self.application.local_model_catalogs())
            .await;
        let mut value = serde_json::to_value(result).expect("catalog result serializes");
        if let Some(error) = error {
            value["ok"] = Value::Bool(false);
            value["error"] = Value::String(error);
            json_response(StatusCode::BAD_GATEWAY, value)
        } else {
            value["ok"] = Value::Bool(true);
            value["status"] = Value::String("ok".into());
            json_response(StatusCode::OK, value)
        }
    }

    fn in_flight_requests(&self) -> Response<Body> {
        let (in_flight, oldest_started_at, by_provider) = self.application.in_flight_snapshot();
        let mut value = json!({"in_flight":in_flight,"by_provider":by_provider});
        if let Some(time) = oldest_started_at {
            value["oldest_started_at"] =
                Value::String(time.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true));
        }
        json_response(StatusCode::OK, value)
    }

    fn delete_session_affinity(&self, request: &Request<Body>) -> Response<Body> {
        let query = query_values(request);
        let session = query.get("session_id");
        let auth_index = query.get("auth_index");
        let name = query.get("name");
        let has_credential = auth_index.is_some() || name.is_some();
        if session.is_some() && has_credential {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({"error":"specify either session_id or credential (auth_index/name), not both"}),
            );
        }
        if session.is_none() && !has_credential {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({"error":"session_id, auth_index, or name is required"}),
            );
        }
        if let Some(session) = session {
            let Some(session) = crate::scheduler::normalize_explicit_id(session) else {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error":"invalid session_id"}),
                );
            };
            let result = self.application.scheduler.invalidate_session_all(session);
            return json_response(
                StatusCode::OK,
                json!({
                    "status":"ok",
                    "session_id":session,
                    "removed":result.removed,
                    "cache_removed":result.cache_removed,
                    "lcp_removed":result.lcp_removed,
                    "active":result.active,
                }),
            );
        }
        let auth_index = auth_index.map(|value| value.trim()).unwrap_or_default();
        let name = name.map(|value| value.trim()).unwrap_or_default();
        if auth_index.is_empty() && name.is_empty() {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({"error":"auth_index or name must not be empty"}),
            );
        }
        let target = self
            .application
            .scheduler
            .credentials()
            .into_iter()
            .find(|auth| {
                if auth_index.is_empty() {
                    auth.id.trim() == name || auth.file_name.trim() == name
                } else {
                    (name.is_empty() || auth.id.trim() == name || auth.file_name.trim() == name)
                        && auth.auth_index.trim() == auth_index
                }
            });
        let Some(target) = target else {
            return json_response(StatusCode::NOT_FOUND, json!({"error":"auth not found"}));
        };
        let result = self
            .application
            .scheduler
            .invalidate_auth_session_affinity(&target.id);
        json_response(
            StatusCode::OK,
            json!({
                "status":"ok",
                "auth_index":target.auth_index,
                "removed":result.removed,
                "cache_removed":result.cache_removed,
                "lcp_removed":result.lcp_removed,
                "active":result.active,
            }),
        )
    }
}

#[derive(serde::Deserialize)]
struct ReleaseInfo {
    #[serde(default)]
    tag_name: String,
    #[serde(default)]
    name: String,
}

async fn read_prefix(body: Body, limit: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(limit);
    let mut stream = body.into_data_stream();
    while bytes.len() < limit {
        match stream.next().await {
            Some(Ok(chunk)) => {
                let remaining = limit - bytes.len();
                bytes.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            }
            Some(Err(_)) | None => break,
        }
    }
    bytes
}

fn query_values(request: &Request<Body>) -> BTreeMap<String, String> {
    let mut values = BTreeMap::new();
    for (key, value) in
        url::form_urlencoded::parse(request.uri().query().unwrap_or_default().as_bytes())
    {
        values
            .entry(key.into_owned())
            .or_insert_with(|| value.into_owned());
    }
    values
}

fn query_value(request: &Request<Body>, key: &str) -> Option<String> {
    query_values(request).remove(key)
}

fn path_parameter(path: &str, anchor: &str) -> Option<String> {
    let segments: Vec<_> = path.split('/').collect();
    let index = segments.iter().rposition(|segment| *segment == anchor)?;
    segments
        .get(index + 1)
        .and_then(|value| decode_path_segment(value))
}

fn trimmed_path_parameter(path: &str, anchor: &str) -> Option<String> {
    path_parameter(path, anchor)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn decode_path_segment(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let high = *bytes.get(index + 1)?;
            let low = *bytes.get(index + 2)?;
            decoded.push((hex(high)? << 4) | hex(low)?);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

fn hex(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        b'A'..=b'F' => Some(value - b'A' + 10),
        _ => None,
    }
}

fn json_response(status: StatusCode, value: Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
        .body(Body::from(value.to_string()))
        .expect("valid JSON response")
}

fn content_disposition(filename: &str) -> Result<HeaderValue, http::header::InvalidHeaderValue> {
    let value = if filename.is_ascii()
        && filename
            .bytes()
            .all(|byte| (0x20..=0x7e).contains(&byte) && byte != b'\r' && byte != b'\n')
    {
        format!(
            "attachment; filename=\"{}\"",
            filename.replace('\\', "\\\\").replace('"', "\\\"")
        )
    } else {
        let encoded = filename
            .as_bytes()
            .iter()
            .map(|byte| {
                if byte.is_ascii_alphanumeric() || b"!#$&+-.^_`|~".contains(byte) {
                    (*byte as char).to_string()
                } else {
                    format!("%{byte:02X}")
                }
            })
            .collect::<String>();
        format!("attachment; filename*=UTF-8''{encoded}")
    };
    HeaderValue::from_str(&value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_parameter_decodes_without_treating_plus_as_space() {
        assert_eq!(
            path_parameter(
                "/v0/management/request-log-by-id/a%2Bb",
                "request-log-by-id"
            ),
            Some("a+b".to_owned())
        );
        assert_eq!(
            path_parameter(
                "/v8/management/observability/logs/errors/error-x.log",
                "errors"
            ),
            Some("error-x.log".to_owned())
        );
        assert_eq!(
            trimmed_path_parameter("/v0/management/requests/%20%20", "requests"),
            None
        );
        assert_eq!(
            trimmed_path_parameter("/v0/management/requests/%20a%2Bb%20", "requests"),
            Some("a+b".to_owned())
        );
    }

    #[test]
    fn content_disposition_safely_encodes_unicode_filenames() {
        assert_eq!(
            content_disposition("error-café.log").unwrap(),
            "attachment; filename*=UTF-8''error-caf%C3%A9.log"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn latest_version_uses_configured_proxy_and_release_headers() {
        use crate::{
            config::Config,
            runtime::{assembly::ApplicationOptions, backends::BackendConfig},
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let proxy = tokio::spawn(async move {
            for (target, location, release) in [
                ("release.invalid/latest", Some("/release"), ""),
                (
                    "release.invalid/release",
                    Some("http://child.release.invalid/final"),
                    "",
                ),
                (
                    "child.release.invalid/final",
                    None,
                    r#"{"tag_name":" v8.2.1 ","name":"ignored"}"#,
                ),
                (
                    "release.invalid/latest",
                    Some("http://other.invalid/final"),
                    "",
                ),
                ("other.invalid/final", None, r#"{"name":" v8.2.2 "}"#),
            ] {
                let (mut socket, request) = loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        request.push(socket.read_u8().await.unwrap());
                    }
                    let request = String::from_utf8(request).unwrap();
                    if request.starts_with("CONNECT ") {
                        socket.write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                        continue;
                    }
                    break (socket, request);
                };
                assert!(request.starts_with(&format!("GET http://{target} HTTP/1.1\r\n")));
                let headers = request.to_ascii_lowercase();
                assert!(headers.contains("accept: application/vnd.github+json\r\n"));
                assert!(headers.contains("user-agent: cliproxyapi\r\n"));
                if target.contains("release.invalid/") {
                    assert!(headers.contains("authorization: bearer fixture-release-token\r\n"));
                } else {
                    assert_eq!(
                        headers
                            .lines()
                            .find(|line| line.starts_with("authorization:")),
                        None
                    );
                }
                if target == "release.invalid/release" {
                    assert!(headers.contains("referer: http://release.invalid/latest\r\n"));
                }
                if target == "child.release.invalid/final" {
                    assert!(headers.contains("referer: http://release.invalid/release\r\n"));
                }
                let response = if let Some(location) = location {
                    format!(
                        "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                } else {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{release}",
                        release.len()
                    )
                };
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let temp = tempfile::tempdir().unwrap();
        let config_path = temp.path().join("config.yaml");
        let auth_dir = temp.path().join("auth");
        let bytes = serde_json::to_vec(&json!({"port":8317,"auth-dir":auth_dir,"proxy-url":format!("http://{address}"),"remote-management":{"disable-control-panel":true},"server":{"github-token":"fixture-release-token"}})).unwrap();
        std::fs::write(&config_path, &bytes).unwrap();
        let app = Application::open(
            Config::parse_yaml(&bytes).unwrap(),
            BackendConfig::Local {
                auth_dir,
                config_path,
            },
            ApplicationOptions {
                local_model: true,
                watch_interval: Duration::from_secs(3600),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let operations = ReadOperations::new(app.clone());
        for version in ["v8.2.1", "v8.2.2"] {
            let response = operations
                .latest_version("http://release.invalid/latest")
                .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"latest-version":version})
            );
        }
        proxy.await.unwrap();
        app.shutdown().await.unwrap();
    }
}
