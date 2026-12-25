//! Home package cache and schema-1 reports, ported from internal/homeplugins and internal/pluginstore.
use crate::{
    home::{HomeClient, HomeError},
    runtime::{Result, RuntimeError},
    transport::{ConnectionPool, ProxyConfig, Transport, TransportProfile, TransportRequest},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, HeaderName, HeaderValue, Method};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::{Cursor, Read},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio_util::sync::CancellationToken;
use url::Url;

fn error(message: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Invalid(message.to_string())
}
fn text<'a>(value: &'a Value, field: &str) -> &'a str {
    value[field].as_str().unwrap_or("").trim()
}
pub(crate) fn platform() -> (&'static str, &'static str, &'static str) {
    (
        if cfg!(target_os = "macos") {
            "darwin"
        } else {
            std::env::consts::OS
        },
        match std::env::consts::ARCH {
            "aarch64" => "arm64",
            "x86_64" => "amd64",
            arch => arch,
        },
        if cfg!(windows) {
            "dll"
        } else if cfg!(target_os = "macos") {
            "dylib"
        } else {
            "so"
        },
    )
}
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}
fn version(value: &str) -> Result<&str> {
    let value = value.trim();
    let value = value.strip_prefix(['v', 'V']).unwrap_or(value);
    if value.is_empty()
        || !value.as_bytes()[0].is_ascii_digit()
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'+' | b'-'))
    {
        return Err(error("invalid plugin version"));
    }
    Ok(value)
}
pub(crate) fn root(config: &Value) -> Result<PathBuf> {
    let directory = text(&config["plugins"], "dir");
    let path = if directory.is_empty() {
        "plugins"
    } else {
        directory
    };
    if path == "~" || path.starts_with("~/") {
        return Ok(PathBuf::from(
            std::env::var_os("HOME").ok_or_else(|| error("home directory is unavailable"))?,
        )
        .join(path.strip_prefix("~/").unwrap_or("")));
    }
    Ok(PathBuf::from(path))
}
fn valid_file_id(id: &str) -> bool {
    let id = id.trim();
    !id.is_empty()
        && !matches!(id, "." | "..")
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}
pub(crate) fn files(root: &Path, id: &str) -> Result<Vec<(String, PathBuf)>> {
    let id = id.trim();
    if !valid_file_id(id) {
        return Err(error("invalid plugin id"));
    }
    let (os, arch, ext) = platform();
    let mut files = Vec::new();
    for directory in [root.join(os).join(arch), root.to_path_buf()] {
        let entries = match std::fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err.into()),
        };
        let mut entries = entries.collect::<std::io::Result<Vec<_>>>()?;
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            if !entry.file_type()?.is_file() {
                continue;
            }
            let path = entry.path();
            if !path
                .extension()
                .is_some_and(|value| value.eq_ignore_ascii_case(ext))
            {
                continue;
            }
            let stem = path.file_stem().and_then(|v| v.to_str()).unwrap_or("");
            let (file_id, ver) = stem
                .rsplit_once("-v")
                .filter(|(file_id, ver)| {
                    valid_file_id(file_id)
                        && ver
                            .trim()
                            .as_bytes()
                            .first()
                            .is_some_and(u8::is_ascii_digit)
                })
                .unwrap_or((stem, ""));
            if file_id == id {
                files.push((ver.to_owned(), path));
            }
        }
    }
    if let Some(best) = (0..files.len()).reduce(|best, index| {
        if super::assembly::version_preferred(&files[index].0, &files[best].0) {
            index
        } else {
            best
        }
    }) {
        let file = files.remove(best);
        files.insert(0, file);
    }
    Ok(files)
}
#[derive(Default)]
pub(crate) struct HomePlugins {
    pub synced: Option<Value>,
    pub pending: Option<(Value, VecDeque<Value>)>,
}
pub(crate) struct Work {
    pub key: Value,
    pub reports: Vec<Value>,
    pub tasks: Vec<Value>,
    pub mark_load: bool,
}
impl HomePlugins {
    pub async fn stage(
        &self,
        config: &Value,
        client: &Arc<HomeClient>,
        transport: &Transport,
        busy: &BTreeSet<String>,
        cancel: &CancellationToken,
    ) -> Result<Work> {
        let plugins = &config["plugins"];
        let key = json!({"enabled":plugins["enabled"],"dir":plugins["dir"],"auth-revision":plugins["auth-revision"],"configs":plugins["configs"]});
        let mut work = Work {
            key,
            reports: Vec::new(),
            tasks: Vec::new(),
            mark_load: plugins["enabled"] == true,
        };
        if self.synced.as_ref() != Some(&work.key) {
            let mut report = report("plugin-sync", "install");
            if plugins["enabled"].as_bool() == Some(true) {
                let root = root(config)?;
                let mut installed = BTreeMap::new();
                if let Some(configs) = plugins["configs"].as_object() {
                    for id in configs.keys() {
                        let found = files(&root, id)?;
                        if let Some((version, _)) = found.first().filter(|(v, _)| !v.is_empty()) {
                            installed.insert(id.clone(), version.clone());
                        }
                    }
                }
                let (os, arch, _) = platform();
                let mut request = json!({"schema_version":1,"goos":os,"goarch":arch});
                if !installed.is_empty() {
                    request["installed_versions"] = json!(installed);
                }
                let fetched = client.plugin_sync(&request, cancel).await;
                let (items, expires) = match fetched {
                    Ok(response)
                        if !unsupported(text(&response["error"], "code"))
                            && !unsupported(text(&response["error"], "type"))
                            && !unsupported(text(&response["error"], "message")) =>
                    {
                        validate_response(&response)?;
                        let expires =
                            chrono::DateTime::parse_from_rfc3339(text(&response, "expires_at"))
                                .map_err(error)?
                                .with_timezone(&chrono::Utc);
                        (
                            response["items"].as_array().cloned().unwrap_or_default(),
                            Some(expires),
                        )
                    }
                    Ok(_) => (legacy_items(config)?, None),
                    Err(HomeError::Server(message)) if unsupported(&message) => {
                        (legacy_items(config)?, None)
                    }
                    Err(err) => return Err(error(err)),
                };
                if let Some(configs) = plugins["configs"].as_object() {
                    for (id, item) in configs {
                        if item["enabled"].as_bool() != Some(true) {
                            continue;
                        }
                        if let Some(ver) = installed.get(id) {
                            let path = files(&root, id)?
                                .into_iter()
                                .find(|(v, _)| v == ver)
                                .map(|(_, p)| p)
                                .unwrap_or_default();
                            report["plugins"].as_array_mut().unwrap().push(json!({"id":id,"version":ver,"path":path,"install_status":"skipped","skipped":true}));
                        }
                    }
                }
                let mut failures = Vec::new();
                for item in &items {
                    let manifest = &item["manifest"];
                    let id = text(manifest, "id");
                    let mut status = json!({"id":id,"version":text(manifest,"version"),"release_tag":text(manifest,"release_tag"),"repository":text(manifest,"repository"),"install_type":install_type(manifest),"install_status":"failed"});
                    match install(
                        config,
                        manifest,
                        &item["auth"],
                        expires,
                        &root,
                        transport,
                        busy.contains(id),
                        cancel,
                    )
                    .await
                    {
                        Ok((path, skipped, overwritten)) => {
                            status["path"] = json!(path);
                            status["skipped"] = json!(skipped);
                            status["overwritten"] = json!(overwritten);
                            status["install_status"] =
                                json!(if skipped { "skipped" } else { "installed" });
                        }
                        Err(err) => {
                            status["error"] = json!(err.to_string());
                            failures.push(err.to_string());
                        }
                    }
                    let statuses = report["plugins"].as_array_mut().unwrap();
                    if let Some(previous) = statuses.iter_mut().find(|s| s["id"] == id) {
                        *previous = status;
                    } else {
                        statuses.push(status);
                    }
                }
                if !failures.is_empty() {
                    return Err(error(failures.join("; ")));
                }
            }
            finish(&mut report, None);
            work.reports.push(report);
        }
        work.tasks = client
            .plugin_tasks(cancel)
            .await
            .map_err(error)?
            .into_iter()
            .filter(|task| text(task, "operation").eq_ignore_ascii_case("delete"))
            .collect();
        Ok(work)
    }
}
pub(crate) fn report(task: &str, phase: &str) -> Value {
    let (os, arch, _) = platform();
    let now = chrono::Utc::now();
    json!({"schema_version":1,"task":task,"status":"success","phase":phase,"ok":true,"started_at":now,"updated_at":now,"platform":{"goos":os,"goarch":arch},"plugins":[]})
}
pub(crate) fn finish(report: &mut Value, err: Option<String>) {
    let now = chrono::Utc::now();
    report["updated_at"] = json!(now);
    report["finished_at"] = json!(now);
    report["ok"] = json!(err.is_none());
    report["status"] = json!(if err.is_none() { "success" } else { "failed" });
    if let Some(err) = err {
        report["error"] = json!(err);
    }
}
fn install_type(manifest: &Value) -> &str {
    let kind = text(&manifest["install"], "type");
    if kind.eq_ignore_ascii_case("direct") {
        "direct"
    } else if kind.is_empty() || kind.eq_ignore_ascii_case("github-release") {
        "github-release"
    } else {
        kind
    }
}
fn pinned_url(raw: &str, https: bool) -> Result<Url> {
    let url = Url::parse(raw).map_err(|_| error("invalid plugin package URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || https && url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(error(
            "plugin package URL must be HTTPS without credentials, query or fragment",
        ));
    }
    Ok(url)
}
pub(crate) fn validate_manifest(manifest: &Value, resolved: bool) -> Result<()> {
    if !valid_id(text(manifest, "id")) {
        return Err(error("invalid plugin id"));
    }
    let ver = version(text(manifest, "version"))?;
    match install_type(manifest) {
        "direct" => {
            if !matches!(manifest["schema_version"].as_u64().unwrap_or(0), 0 | 2) {
                return Err(error("unsupported plugin manifest schema"));
            }
            let artifacts = manifest["install"]["artifacts"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            if artifacts.is_empty() {
                if resolved {
                    return Err(error(
                        "direct plugin sync manifest requires pinned artifacts",
                    ));
                }
                let url = Url::parse(text(manifest, "source_url"))
                    .map_err(|_| error("invalid plugin source URL"))?;
                if !matches!(url.scheme(), "http" | "https")
                    || url.host_str().is_none()
                    || sensitive_query(&url)
                {
                    return Err(error("invalid plugin source URL"));
                }
            }
            for artifact in artifacts {
                if resolved {
                    pinned_url(text(artifact, "url"), true)?;
                } else {
                    let url = Url::parse(text(artifact, "url"))
                        .map_err(|_| error("invalid plugin artifact URL"))?;
                    if !matches!(url.scheme(), "http" | "https")
                        || url.host_str().is_none()
                        || sensitive_query(&url)
                    {
                        return Err(error("invalid plugin artifact URL"));
                    }
                }
                if text(artifact, "goos").is_empty()
                    || text(artifact, "goarch").is_empty()
                    || text(artifact, "sha256").len() != 64
                    || !text(artifact, "sha256")
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit())
                    || artifact["size"].as_i64().unwrap_or(0) < 0
                {
                    return Err(error("invalid plugin artifact"));
                }
            }
        }
        "github-release" => {
            let url = pinned_url(text(manifest, "repository"), true)?;
            let segments: Vec<_> = url.path().trim_matches('/').split('/').collect();
            if url.host_str() != Some("github.com")
                || segments.len() != 2
                || segments.iter().any(|v| v.is_empty())
                || segments[1].ends_with(".git")
            {
                return Err(error(
                    "repository must be https://github.com/{owner}/{repo}",
                ));
            }
            if version(text(manifest, "release_tag"))? != ver {
                return Err(error("release tag does not match plugin version"));
            }
        }
        _ => return Err(error("unsupported plugin install type")),
    }
    Ok(())
}
#[derive(Deserialize)]
pub(crate) struct ResolvedAuth {
    #[serde(rename = "match")]
    rule: String,
    #[serde(default)]
    apply_to: Vec<String>,
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    token: String,
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
    #[serde(default)]
    header_name: String,
    #[serde(default)]
    header_value: String,
}
impl Drop for ResolvedAuth {
    fn drop(&mut self) {
        for secret in [
            &mut self.token,
            &mut self.username,
            &mut self.password,
            &mut self.header_value,
        ] {
            unsafe {
                secret.as_bytes_mut().fill(0);
            }
        }
    }
}
fn auths(value: &Value) -> Result<Vec<ResolvedAuth>> {
    let mut auth: Vec<ResolvedAuth> = if value.is_null() {
        Vec::new()
    } else {
        serde_json::from_value(value.clone())?
    };
    for item in &mut auth {
        item.rule = item.rule.trim().to_owned();
        item.kind = item.kind.trim().to_ascii_lowercase();
        for kind in &mut item.apply_to {
            *kind = kind.trim().to_ascii_lowercase();
        }
        pinned_url(&item.rule, true)?;
        if item
            .apply_to
            .iter()
            .any(|kind| !matches!(kind.as_str(), "registry" | "metadata" | "artifact"))
        {
            return Err(error("unsupported resolved auth apply_to"));
        }
        let decode = |v: &str| {
            STANDARD
                .decode(v)
                .map_err(|_| error("invalid resolved auth secret"))
        };
        match item.kind.as_str() {
            "" | "none" => {}
            "bearer" | "github-token" => {
                if decode(&item.token)?.is_empty() {
                    return Err(error("empty resolved token"));
                }
            }
            "basic" => {
                if decode(&item.username)?.is_empty() || decode(&item.password)?.is_empty() {
                    return Err(error("incomplete resolved basic auth"));
                }
            }
            "header" => {
                HeaderName::from_bytes(item.header_name.as_bytes())
                    .map_err(|_| error("invalid resolved header name"))?;
                let bytes = decode(&item.header_value)?;
                if bytes.is_empty() {
                    return Err(error("empty resolved header value"));
                }
                HeaderValue::from_bytes(&bytes)
                    .map_err(|_| error("invalid resolved header value"))?;
            }
            _ => return Err(error("unsupported resolved auth type")),
        }
    }
    Ok(auth)
}
fn validate_response(response: &Value) -> Result<()> {
    if response["schema_version"] != 1 {
        return Err(error("unsupported plugin sync schema_version"));
    }
    let expires = chrono::DateTime::parse_from_rfc3339(text(response, "expires_at"))
        .map_err(|_| error("missing plugin sync expiry"))?;
    if expires <= chrono::Utc::now() {
        return Err(error("plugin sync response expired"));
    }
    let mut ids = BTreeSet::new();
    if !response["items"].is_null() && !response["items"].is_array() {
        return Err(error("invalid plugin sync items"));
    }
    for item in response["items"].as_array().into_iter().flatten() {
        validate_manifest(&item["manifest"], true)?;
        auths(&item["auth"])?;
        if !ids.insert(text(&item["manifest"], "id")) {
            return Err(error("duplicate plugin sync id"));
        }
    }
    Ok(())
}
pub(crate) fn store_auth_field<'a>(auth: &'a Value, key: &str) -> &'a Value {
    let canonical = match key {
        "apply-to" => "apply_to",
        "token-env" => "token_env",
        "username-env" => "username_env",
        "password-env" => "password_env",
        "header-name" => "header_name",
        "header-value-env" => "header_value_env",
        "allow-insecure" => "allow_insecure",
        other => other,
    };
    auth.get(canonical)
        .or_else(|| auth.get(key))
        .unwrap_or(&Value::Null)
}

pub(crate) fn request_headers(
    config: &Value,
    url: &Url,
    kind: &str,
    auth: &[ResolvedAuth],
    resolved: bool,
) -> Result<HeaderMap> {
    let legacy = (!resolved)
        .then(|| {
            config["plugins"]["store-auth"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|item| {
                    auth_matches(text(item, "match"), url)
                        && store_auth_field(item, "apply-to")
                            .as_array()
                            .is_none_or(|kinds| {
                                kinds.is_empty()
                                    || kinds.iter().any(|value| {
                                        value.as_str().is_some_and(|value| {
                                            value.trim().eq_ignore_ascii_case(kind)
                                        })
                                    })
                            })
                })
        })
        .flatten();
    if sensitive_query(url) {
        return Err(error("plugin store URL contains sensitive query parameter"));
    }
    if !matches!(url.scheme(), "http" | "https")
        || url.scheme() == "http"
            && !legacy.is_some_and(|item| store_auth_field(item, "allow-insecure") == true)
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(error("plugin store URL must use https without credentials"));
    }
    let mut headers = HeaderMap::new();
    if let Some(item) = auth.iter().find(|item| {
        auth_matches(&item.rule, url)
            && (item.apply_to.is_empty() || item.apply_to.iter().any(|value| value == kind))
    }) {
        let decode = |value: &str| {
            STANDARD
                .decode(value)
                .map_err(|_| error("invalid resolved auth secret"))
        };
        let pair = match item.kind.as_str() {
            "" | "none" => None,
            "bearer" | "github-token" => {
                let mut bytes = b"Bearer ".to_vec();
                bytes.extend(decode(&item.token)?);
                Some((HeaderName::from_static("authorization"), bytes))
            }
            "basic" => {
                let mut bytes = decode(&item.username)?;
                bytes.push(b':');
                bytes.extend(decode(&item.password)?);
                let value = format!("Basic {}", STANDARD.encode(&bytes));
                bytes.fill(0);
                Some((HeaderName::from_static("authorization"), value.into_bytes()))
            }
            "header" => Some((
                HeaderName::from_bytes(item.header_name.trim().as_bytes())
                    .map_err(|_| error("invalid resolved header name"))?,
                decode(&item.header_value)?,
            )),
            _ => return Err(error("unsupported resolved auth type")),
        };
        if let Some((name, mut value)) = pair {
            let header =
                HeaderValue::from_bytes(&value).map_err(|_| error("invalid plugin auth header"))?;
            value.fill(0);
            headers.insert(name, header);
        }
        return Ok(headers);
    }
    if let Some(item) = legacy {
        let required = |field: &str| {
            std::env::var(store_auth_field(item, field).as_str().unwrap_or("").trim())
                .ok()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
                .ok_or_else(|| error(format!("plugin store missing {field}")))
        };
        match text(item, "type").to_ascii_lowercase().as_str() {
            "" | "none" => {}
            "bearer" | "github-token" => {
                headers.insert(
                    "authorization",
                    HeaderValue::from_str(&format!("Bearer {}", required("token-env")?))
                        .map_err(|_| error("invalid plugin auth header"))?,
                );
            }
            "basic" => {
                headers.insert(
                    "authorization",
                    HeaderValue::from_str(&format!(
                        "Basic {}",
                        STANDARD.encode(format!(
                            "{}:{}",
                            required("username-env")?,
                            required("password-env")?
                        ))
                    ))
                    .map_err(|_| error("invalid plugin auth header"))?,
                );
            }
            "header" => {
                headers.insert(
                    HeaderName::from_bytes(
                        store_auth_field(item, "header-name")
                            .as_str()
                            .unwrap_or("")
                            .trim()
                            .as_bytes(),
                    )
                    .map_err(|_| error("invalid plugin auth header"))?,
                    HeaderValue::from_str(&required("header-value-env")?)
                        .map_err(|_| error("invalid plugin auth header"))?,
                );
            }
            _ => return Err(error("unsupported plugin store auth type")),
        }
    } else if url.scheme() == "https"
        && url.host_str() == Some("api.github.com")
        && url.port_or_known_default() == Some(443)
    {
        let token = [
            config["github-token"].as_str().unwrap_or("").to_owned(),
            std::env::var("GITHUB_TOKEN").unwrap_or_default(),
            std::env::var("github_token").unwrap_or_default(),
            if std::env::var("GITSTORE_GIT_URL")
                .unwrap_or_default()
                .to_ascii_lowercase()
                .contains("github.com")
            {
                std::env::var("GITSTORE_GIT_TOKEN").unwrap_or_default()
            } else {
                String::new()
            },
        ]
        .into_iter()
        .find(|value| !value.trim().is_empty());
        if let Some(token) = token {
            headers.insert(
                "authorization",
                HeaderValue::from_str(&format!("Bearer {}", token.trim()))
                    .map_err(|_| error("invalid GitHub auth header"))?,
            );
        }
    }
    Ok(headers)
}

#[derive(Default)]
struct GitHubCooldown {
    retry_at: chrono::DateTime<chrono::Utc>,
    failures: u8,
}
static GITHUB_COOLDOWNS: std::sync::LazyLock<std::sync::Mutex<BTreeMap<String, GitHubCooldown>>> =
    std::sync::LazyLock::new(Default::default);
fn github_identity(config: &Value, url: &Url, headers: &HeaderMap) -> Option<String> {
    if url.scheme() != "https"
        || url.host_str() != Some("api.github.com")
        || url.port_or_known_default() != Some(443)
    {
        return None;
    }
    let mut digest = Sha256::new();
    digest.update(text(config, "proxy-url"));
    let mut entries: Vec<_> = headers.iter().collect();
    entries.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
    for (name, value) in entries {
        digest.update([0]);
        digest.update(name.as_str());
        digest.update([0]);
        digest.update(value.as_bytes());
    }
    Some(format!("{:x}", digest.finalize()))
}
fn github_observe(
    key: &str,
    status: http::StatusCode,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<()> {
    let now = chrono::Utc::now();
    let value = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .trim()
    };
    let remaining_zero = value("x-ratelimit-remaining") == "0";
    let mut retry = value("retry-after")
        .parse::<i64>()
        .ok()
        .filter(|seconds| (0..=i64::MAX / 1_000_000_000).contains(seconds))
        .and_then(|seconds| now.checked_add_signed(chrono::TimeDelta::seconds(seconds)))
        .or_else(|| {
            httpdate::parse_http_date(value("retry-after"))
                .ok()
                .map(chrono::DateTime::from)
        });
    let limited = status.as_u16() == 429
        || status.as_u16() == 403
            && (remaining_zero || retry.is_some() || {
                let message: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
                let message = text(&message, "message").to_ascii_lowercase();
                [
                    "secondary rate limit",
                    "api rate limit exceeded",
                    "abuse detection",
                ]
                .iter()
                .any(|value| message.contains(value))
            });
    let mut entries = GITHUB_COOLDOWNS.lock().unwrap_or_else(|e| e.into_inner());
    entries.retain(|_, entry| now - entry.retry_at < chrono::TimeDelta::hours(1));
    if !limited && !remaining_zero {
        if status.is_success() && entries.get(key).is_some_and(|entry| now >= entry.retry_at) {
            entries.remove(key);
        }
        return Ok(());
    }
    if remaining_zero {
        let reset = value("x-ratelimit-reset")
            .parse::<i64>()
            .ok()
            .filter(|seconds| *seconds > 0)
            .and_then(|seconds| chrono::DateTime::from_timestamp(seconds, 0));
        retry = retry.max(reset);
    }
    let retry = retry.filter(|retry| *retry > now);
    if retry.is_none() && !limited {
        return Ok(());
    }
    let entry = entries.entry(key.to_owned()).or_default();
    let retry = retry.unwrap_or_else(|| {
        let delay = (60i64 << entry.failures).min(3600);
        entry.failures = (entry.failures + 1).min(6);
        now + chrono::TimeDelta::seconds(delay)
    });
    entry.retry_at = entry.retry_at.max(retry);
    if limited {
        return Err(RuntimeError::PluginStoreRateLimit {
            retry_at: entry.retry_at,
        });
    }
    Ok(())
}

pub(crate) async fn download(
    config: &Value,
    raw: &str,
    kind: &str,
    auth: &[ResolvedAuth],
    expires: Option<chrono::DateTime<chrono::Utc>>,
    transport: &Transport,
    limit: u64,
    cancel: &CancellationToken,
    prepared_headers: Option<&HeaderMap>,
) -> Result<Vec<u8>> {
    let mut url = Url::parse(raw).map_err(|_| error("invalid plugin download URL"))?;
    for redirects in 0..=10 {
        if expires.is_some_and(|expires| chrono::Utc::now() >= expires) {
            return Err(error("plugin sync response expired"));
        }
        let mut headers = if redirects == 0 {
            match prepared_headers {
                Some(headers) => headers.clone(),
                None => request_headers(config, &url, kind, auth, expires.is_some())?,
            }
        } else {
            request_headers(config, &url, kind, auth, expires.is_some())?
        };
        let authenticated = !headers.is_empty();
        let rate_key = github_identity(config, &url, &headers);
        if let Some(key) = &rate_key {
            if let Some(entry) = GITHUB_COOLDOWNS
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(key)
                .filter(|entry| chrono::Utc::now() < entry.retry_at)
            {
                return Err(RuntimeError::PluginStoreRateLimit {
                    retry_at: entry.retry_at,
                });
            }
        }
        if !headers.contains_key("user-agent") {
            headers.insert("user-agent", HeaderValue::from_static("CLIProxyAPI"));
        }
        if !headers.contains_key("accept") {
            headers.insert(
                "accept",
                HeaderValue::from_static(if kind == "metadata" {
                    "application/vnd.github+json"
                } else if kind == "registry" {
                    "application/json"
                } else {
                    "application/octet-stream"
                }),
            );
        }
        let proxy = match text(config, "proxy-url") {
            "" => ProxyConfig::Inherit,
            "direct" | "none" => ProxyConfig::Direct,
            value => ProxyConfig::Explicit(Arc::from(value)),
        };
        let request = TransportRequest {
            method: Method::GET,
            uri: url.as_str().parse().map_err(error)?,
            headers,
            ordered_headers: Vec::new(),
            body: Bytes::new(),
            profile: TransportProfile::Standard,
            proxy,
            tls: None,
            pool: ConnectionPool::Shared,
            timeout: None,
        };
        let response = tokio::select! {_=cancel.cancelled()=>return Err(error("plugin sync cancelled")),response=transport.send(request)=>response.map_err(|_|error("plugin package download failed"))?};
        if let Some(key) = &rate_key {
            github_observe(key, response.status, &response.headers, &[])?;
        }
        if matches!(response.status.as_u16(), 301 | 302 | 303 | 307 | 308) {
            if redirects == 10 {
                return Err(error("stopped after 10 redirects"));
            }
            let location = response
                .headers
                .get("location")
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| error("plugin redirect missing location"))?;
            url = url
                .join(location)
                .map_err(|_| error("invalid plugin redirect"))?;
            continue;
        }
        let status = response.status;
        let response_headers = response.headers;
        let mut stream = response.body.into_data_stream();
        let mut data = Vec::new();
        while let Some(chunk) = tokio::select! {_=cancel.cancelled()=>return Err(error("plugin sync cancelled")),chunk=stream.next()=>chunk}
        {
            let chunk = chunk.map_err(|_| error("read plugin package failed"))?;
            if !status.is_success() {
                let count = chunk.len().min(4096 - data.len());
                data.extend_from_slice(&chunk[..count]);
                if data.len() == 4096 {
                    break;
                }
            } else {
                if limit > 0 && (data.len() as u64).saturating_add(chunk.len() as u64) > limit {
                    return Err(error("artifact exceeds declared size"));
                }
                data.extend_from_slice(&chunk);
            }
        }
        if !status.is_success() {
            if let Some(key) = &rate_key {
                github_observe(key, status, &response_headers, &data)?;
            }
            return Err(error(if authenticated {
                format!("unexpected status {}", status.as_u16())
            } else {
                format!(
                    "unexpected status {}: {}",
                    status.as_u16(),
                    String::from_utf8_lossy(&data).trim()
                )
            }));
        }
        return Ok(data);
    }
    unreachable!()
}
async fn download_asset(
    config: &Value,
    asset: &Value,
    auth: &[ResolvedAuth],
    expires: Option<chrono::DateTime<chrono::Utc>>,
    transport: &Transport,
    cancel: &CancellationToken,
) -> Result<Vec<u8>> {
    let api = text(asset, "url");
    let browser = text(asset, "browser_download_url");
    let api_authenticated = Url::parse(api).is_ok_and(|url| {
        request_headers(config, &url, "artifact", auth, expires.is_some())
            .is_ok_and(|headers| !headers.is_empty())
    });
    let url = if !api.is_empty() && (browser.is_empty() || api_authenticated) {
        api
    } else {
        browser
    };
    download(
        config, url, "artifact", auth, expires, transport, 0, cancel, None,
    )
    .await
}

pub(crate) async fn install(
    config: &Value,
    manifest: &Value,
    auth_value: &Value,
    expires: Option<chrono::DateTime<chrono::Utc>>,
    root: &Path,
    transport: &Transport,
    busy: bool,
    cancel: &CancellationToken,
) -> Result<(PathBuf, bool, bool)> {
    install_with_release(
        config,
        manifest,
        auth_value,
        expires,
        root,
        transport,
        || async { busy },
        cancel,
        None,
    )
    .await
}

pub(crate) async fn install_with_release<F, Fut>(
    config: &Value,
    manifest: &Value,
    auth_value: &Value,
    expires: Option<chrono::DateTime<chrono::Utc>>,
    root: &Path,
    transport: &Transport,
    plugin_loaded: F,
    cancel: &CancellationToken,
    release: Option<&Value>,
) -> Result<(PathBuf, bool, bool)>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: std::future::Future<Output = bool> + Send,
{
    let auth = auths(auth_value)?;
    let (os, arch, ext) = platform();
    let id = text(manifest, "id");
    let ver = version(text(manifest, "version"))?;
    let mut plan = manifest["install"].clone();
    if install_type(manifest) == "direct" && plan["artifacts"].as_array().is_none_or(Vec::is_empty)
    {
        let registry: Value = serde_json::from_slice(
            &download(
                config,
                text(manifest, "source_url"),
                "registry",
                &auth,
                expires,
                transport,
                0,
                cancel,
                None,
            )
            .await?,
        )?;
        let plugin = registry["plugins"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|p| text(p, "id") == id)
            .ok_or_else(|| error("direct install plugin not found in source"))?;
        plan = if version(text(plugin, "version"))? == ver {
            plugin["install"].clone()
        } else {
            plugin["versions"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|v| version(text(v, "version")).ok() == Some(ver))
                .ok_or_else(|| error("direct install version not found in source"))?["install"]
                .clone()
        };
        let kind = text(&plan, "type");
        if !kind.is_empty() && !kind.eq_ignore_ascii_case("direct") {
            return Err(error("direct install version resolved as non-direct"));
        }
        plan["type"] = json!("direct");
        let mut resolved = manifest.clone();
        resolved["install"] = plan.clone();
        validate_manifest(&resolved, false)?;
    }
    let archive = if install_type(manifest) == "direct" {
        let artifact = plan["artifacts"]
            .as_array()
            .ok_or_else(|| error("direct install artifacts missing"))?
            .iter()
            .find(|a| {
                normalize_platform(text(a, "goos"), false) == os
                    && normalize_platform(text(a, "goarch"), true) == arch
            })
            .ok_or_else(|| error("artifact not found for current platform"))?;
        let bytes = download(
            config,
            text(artifact, "url"),
            "artifact",
            &auth,
            expires,
            transport,
            artifact["size"].as_u64().unwrap_or(0),
            cancel,
            None,
        )
        .await?;
        if format!("{:x}", Sha256::digest(&bytes)) != text(artifact, "sha256").to_ascii_lowercase()
        {
            return Err(error("artifact checksum mismatch"));
        }
        bytes
    } else {
        let fetched;
        let release = if let Some(release) = release {
            release
        } else {
            let repository = Url::parse(text(manifest, "repository")).map_err(error)?;
            let mut url = Url::parse("https://api.github.com").unwrap();
            url.path_segments_mut().unwrap().extend(["repos"]);
            for segment in repository
                .path_segments()
                .unwrap()
                .filter(|v| !v.is_empty())
            {
                url.path_segments_mut().unwrap().push(segment);
            }
            url.path_segments_mut().unwrap().extend([
                "releases",
                "tags",
                text(manifest, "release_tag"),
            ]);
            fetched = serde_json::from_slice::<Value>(
                &download(
                    config,
                    url.as_str(),
                    "metadata",
                    &auth,
                    expires,
                    transport,
                    0,
                    cancel,
                    None,
                )
                .await?,
            )?;
            &fetched
        };
        if version(text(release, "tag_name"))? != ver {
            return Err(error("release version mismatch"));
        }
        let name = format!("{id}_{ver}_{os}_{arch}.zip");
        let assets = release["assets"]
            .as_array()
            .ok_or_else(|| error("release assets missing"))?;
        let mut downloaded = Vec::new();
        for target in [&name, "checksums.txt"] {
            let asset = assets
                .iter()
                .rev()
                .find(|a| text(a, "name") == target)
                .ok_or_else(|| error("release asset missing"))?;
            downloaded
                .push(download_asset(config, asset, &auth, expires, transport, cancel).await?);
        }
        let mut expected = None;
        for (index, line) in std::str::from_utf8(&downloaded[1])
            .map_err(error)?
            .lines()
            .enumerate()
        {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut fields = line.split_whitespace();
            let hash = fields.next().unwrap();
            let filename = fields
                .next()
                .ok_or_else(|| error(format!("line {}: invalid checksum entry", index + 1)))?;
            if hash.len() != 64 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(error(format!("line {}: invalid sha256", index + 1)));
            }
            if filename.strip_prefix('*').unwrap_or(filename) == name {
                expected = Some(hash);
            }
        }
        let expected = expected.ok_or_else(|| error("archive checksum missing"))?;
        if format!("{:x}", Sha256::digest(&downloaded[0])) != expected.to_ascii_lowercase() {
            return Err(error("archive checksum mismatch"));
        }
        downloaded.remove(0)
    };
    install_archive(
        archive,
        id,
        ver,
        root,
        (os, arch, ext),
        plugin_loaded,
        cancel,
    )
    .await
}

async fn install_archive<F, Fut>(
    archive: Vec<u8>,
    id: &str,
    ver: &str,
    root: &Path,
    (os, arch, ext): (&str, &str, &str),
    plugin_loaded: F,
    cancel: &CancellationToken,
) -> Result<(PathBuf, bool, bool)>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: std::future::Future<Output = bool> + Send,
{
    let mut archive = zip::ZipArchive::new(Cursor::new(archive)).map_err(error)?;
    let target_name = format!("{id}.{ext}");
    let versioned = format!("{id}-v{ver}.{ext}");
    let mut library = None;
    let mut mode = 0o755;
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index).map_err(error)?;
        let name = entry.name().map_err(error)?;
        if name.trim().is_empty() || name.contains('\\') || name.starts_with('/') {
            return Err(error("invalid plugin zip path"));
        }
        let mut cleaned = Vec::new();
        for component in name.split('/') {
            match component {
                "" | "." => {}
                ".." => {
                    if cleaned.pop().is_none() {
                        return Err(error("plugin zip entry escapes archive root"));
                    }
                }
                part => cleaned.push(part),
            }
        }
        let clean = cleaned.join("/");
        if clean.is_empty() {
            return Err(error("invalid plugin zip path"));
        }
        let permissions = entry.unix_mode().unwrap_or(0);
        if entry.is_dir() && matches!(permissions & 0o170000, 0 | 0o040000) {
            continue;
        }
        if permissions & 0o170000 != 0 && permissions & 0o170000 != 0o100000 {
            return Err(error("plugin zip entry is not a regular file"));
        }
        if ![".dylib", ".dll", ".so"]
            .iter()
            .any(|ext| clean.to_lowercase().ends_with(ext))
        {
            continue;
        }
        if clean != target_name && clean != versioned {
            return Err(error(
                "dynamic library must have target filename at zip root",
            ));
        }
        if library.is_some() {
            return Err(error("multiple target dynamic libraries"));
        }
        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes).map_err(error)?;
        mode = permissions & 0o777;
        if mode == 0 {
            mode = 0o755;
        }
        library = Some(bytes);
    }
    let bytes = library.ok_or_else(|| error("zip does not contain target dynamic library"))?;
    let path = root.join(os).join(arch).join(versioned);
    let existing = match std::fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => return Err(err.into()),
    };
    let overwritten = existing.is_some();
    if existing.as_ref() == Some(&bytes) {
        return Ok((path, true, true));
    }
    if overwritten && os == "windows" && plugin_loaded().await {
        return Err(RuntimeError::PluginStoreLoadedLocked(
            "loaded plugin library cannot be overwritten while the server is running".into(),
        ));
    }
    if cancel.is_cancelled() {
        return Err(error("plugin sync cancelled"));
    }
    let parent = path.parent().unwrap();
    std::fs::create_dir_all(parent)?;
    let temporary = parent.join(format!(".{id}.{}.tmp", uuid::Uuid::new_v4()));
    let written = (|| {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(mode))?;
        }
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        if cfg!(windows) && path.exists() {
            std::fs::remove_file(&path)?;
        }
        std::fs::rename(&temporary, &path)?;
        Result::<()>::Ok(())
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written?;
    Ok((path, false, overwritten))
}

fn unsupported(message: &str) -> bool {
    matches!(
        message
            .trim()
            .to_ascii_lowercase()
            .trim_start_matches("err "),
        "plugin_sync_unsupported"
            | "unsupported key"
            | "wrong number of arguments for 'get' command"
    )
}
fn legacy_items(config: &Value) -> Result<Vec<Value>> {
    let mut items = Vec::new();
    if let Some(configs) = config["plugins"]["configs"].as_object() {
        for (id, item) in configs {
            if item["enabled"] != true || !item["store"].is_object() {
                continue;
            }
            let mut manifest = item["store"].clone();
            if let Some(fields) = manifest.as_object_mut() {
                for name in ["schema-version", "release-tag", "source-url"] {
                    if let Some(value) = fields.remove(name) {
                        fields.insert(name.replace('-', "_"), value);
                    }
                }
                if !fields.contains_key("id") {
                    fields.insert("id".into(), json!(id));
                }
            }
            validate_manifest(&manifest, false)?;
            items.push(json!({"manifest":manifest}));
        }
    }
    Ok(items)
}
pub(crate) fn auth_matches(raw: &str, url: &Url) -> bool {
    let Ok(rule) = Url::parse(raw) else {
        return false;
    };
    let path = rule.path();
    url.origin() == rule.origin()
        && (path == "/"
            || path.is_empty()
            || url.path() == path
            || url
                .path()
                .starts_with(&format!("{}/", path.trim_end_matches('/'))))
}

fn normalize_platform(value: &str, arch: bool) -> String {
    let value = value.trim().to_ascii_lowercase();
    match (arch, value.as_str()) {
        (false, "mac" | "macos" | "osx") => "darwin".into(),
        (true, "x64" | "x86_64") => "amd64".into(),
        (true, "aarch64") => "arm64".into(),
        _ => value,
    }
}

impl HomePlugins {
    pub async fn finalize(
        &mut self,
        client: &HomeClient,
        node_id: &str,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let Some((key, reports)) = self.pending.as_mut() else {
            return Ok(());
        };
        let node_id = node_id.trim();
        while let Some(report) = reports.front_mut() {
            if node_id.is_empty() && report["task"] == "plugin-delete" {
                return Err(error("home node id is empty"));
            }
            if !node_id.is_empty() {
                report["node_id"] = json!(node_id);
                let payload = serde_json::to_vec(report)?;
                loop {
                    match client.plugin_status(&payload, cancel).await {
                        Ok(()) => break,
                        Err(err) => tracing::warn!(%err,"Home plugin status finalization failed"),
                    }
                    tokio::select! {_=cancel.cancelled()=>return Err(error("plugin finalization cancelled")),_=tokio::time::sleep(std::time::Duration::from_secs(1))=>{}}
                }
            }
            reports.pop_front();
        }
        self.synced = Some(key.clone());
        self.pending = None;
        Ok(())
    }
}

fn sensitive_query(url: &Url) -> bool {
    url.query_pairs().any(|(key, _)| {
        matches!(
            key.trim().to_ascii_lowercase().as_str(),
            "token" | "access_token" | "access_key" | "secret" | "secret_key" | "api_key"
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deletion_retains_other_plugin_ids_with_version_separators() {
        let root = tempfile::tempdir().unwrap();
        let (os, arch, ext) = platform();
        let directories = [root.path().to_path_buf(), root.path().join(os).join(arch)];
        let matching = ["alpha", "alpha-v1", "alpha-v2.0", "alpha-v3+build~meta"];
        let retained = [
            "alpha-v1-v2",
            "alpha-v1-v3+build~meta",
            "alpha-vnext",
            "alpha-v",
            "alpha-V4",
            "alphabet-v2",
        ];
        for directory in &directories {
            std::fs::create_dir_all(directory).unwrap();
            for stem in matching.iter().chain(&retained) {
                std::fs::write(directory.join(format!("{stem}.{ext}")), stem).unwrap();
            }
        }
        let mut versions: Vec<_> = files(root.path(), "alpha-v1")
            .unwrap()
            .into_iter()
            .map(|(version, _)| version)
            .collect();
        versions.sort();
        assert_eq!(versions, ["2", "2", "3+build~meta", "3+build~meta"]);
        let selected = files(root.path(), " alpha ").unwrap();
        assert_eq!(selected.len(), matching.len() * directories.len());
        for (_, path) in selected {
            std::fs::remove_file(path).unwrap();
        }
        for directory in &directories {
            for stem in matching {
                assert!(!directory.join(format!("{stem}.{ext}")).exists());
            }
            for stem in retained {
                assert_eq!(
                    std::fs::read(directory.join(format!("{stem}.{ext}"))).unwrap(),
                    stem.as_bytes()
                );
            }
        }
        assert!(files(root.path(), "alpha").unwrap().is_empty());
        for id in ["_plugin".to_owned(), "p".repeat(129)] {
            let path = root.path().join(format!("{id}-v1~local.{ext}"));
            std::fs::write(&path, b"library").unwrap();
            assert_eq!(files(root.path(), &id).unwrap(), [("1~local".into(), path)]);
        }
    }

    #[tokio::test]
    async fn missing_node_id_retains_delete_status_until_it_can_be_acknowledged() {
        use crate::home::{
            HomeConfig,
            resp::{Connection, Frame},
        };
        use tokio::{io::AsyncWriteExt, net::TcpListener};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let authority = listener.local_addr().unwrap().to_string();
        let transport = Arc::new(Transport::new(Default::default()).unwrap());
        let client = HomeClient::new(HomeConfig::new(authority), transport);
        let cancel = CancellationToken::new();
        let key = json!({"revision":2});
        let previous_key = json!({"revision":1});
        let mut sync = HomePlugins {
            synced: Some(previous_key.clone()),
            ..Default::default()
        };
        sync.finalize(&client, "", &cancel).await.unwrap();
        assert_eq!(sync.synced, Some(previous_key.clone()));
        let mut install_report = report("plugin-sync", "install");
        finish(&mut install_report, None);
        sync.pending = Some((key.clone(), [install_report].into()));
        sync.finalize(&client, "", &cancel).await.unwrap();
        assert!(sync.pending.is_none());
        assert_eq!(sync.synced, Some(key.clone()));
        sync.synced = Some(previous_key.clone());
        let mut deletion = report("plugin-delete", "delete");
        deletion["task_id"] = json!(7);
        deletion["plugins"] = json!([{"id":"alpha","install_status":"deleted"}]);
        finish(&mut deletion, None);
        sync.pending = Some((key.clone(), [deletion.clone()].into()));
        for node_id in ["", " \t "] {
            let err = sync.finalize(&client, node_id, &cancel).await.unwrap_err();
            assert_eq!(err.to_string(), "home node id is empty");
            assert_eq!(sync.synced, Some(previous_key.clone()));
            assert_eq!(sync.pending.as_ref().unwrap().0, key);
            assert_eq!(sync.pending.as_ref().unwrap().1, [deletion.clone()]);
        }
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut connection = Connection::new(socket);
            let Frame::Array(Some(args)) = connection.receive().await.unwrap() else {
                panic!()
            };
            let args: Vec<_> = args
                .into_iter()
                .map(|arg| arg.bytes().unwrap().unwrap())
                .collect();
            assert_eq!(args[0], "RPUSH");
            assert_eq!(args[1], "plugin-status");
            let payload: Value = serde_json::from_slice(&args[2]).unwrap();
            connection.stream.write_all(b":1\r\n").await.unwrap();
            payload
        });
        sync.finalize(&client, " node-a ", &cancel).await.unwrap();
        assert!(sync.pending.is_none());
        assert_eq!(sync.synced, Some(key));
        deletion["node_id"] = json!("node-a");
        assert_eq!(peer.await.unwrap(), deletion);
    }

    #[test]
    fn normalized_store_auth_fields_match_yaml_aliases() {
        let url = Url::parse("http://catalog.example/registry").unwrap();
        for rule in [
            json!({"match":"http://catalog.example","type":"none","allow_insecure":true,"apply_to":["artifact"]}),
            json!({"match":"http://catalog.example","type":"none","allow-insecure":true,"apply-to":["artifact"]}),
        ] {
            let config = json!({"plugins":{"store-auth":[rule]}});
            assert!(
                request_headers(&config, &url, "artifact", &[], false)
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn windows_overwrite_checks_live_loaded_state_after_identical_bytes() {
        use std::io::Write;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let directory = tempfile::tempdir().unwrap();
        let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
        writer
            .start_file("fixture.dll", zip::write::SimpleFileOptions::default())
            .unwrap();
        writer.write_all(b"new-library").unwrap();
        let archive = writer.finish().unwrap().into_inner();
        let loaded = AtomicBool::new(false);
        let calls = AtomicUsize::new(0);
        let plugin_loaded = || async {
            calls.fetch_add(1, Ordering::SeqCst);
            loaded.load(Ordering::SeqCst)
        };
        let cancel = CancellationToken::new();
        let (path, skipped, overwritten) = install_archive(
            archive.clone(),
            "fixture",
            "1.0",
            directory.path(),
            ("windows", "amd64", "dll"),
            &plugin_loaded,
            &cancel,
        )
        .await
        .unwrap();
        assert!(!skipped && !overwritten);
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        loaded.store(true, Ordering::SeqCst);
        let (_, skipped, overwritten) = install_archive(
            archive.clone(),
            "fixture",
            "1.0",
            directory.path(),
            ("windows", "amd64", "dll"),
            &plugin_loaded,
            &cancel,
        )
        .await
        .unwrap();
        assert!(skipped && overwritten);
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        std::fs::write(&path, b"old-library").unwrap();
        let failure = install_archive(
            archive.clone(),
            "fixture",
            "1.0",
            directory.path(),
            ("windows", "amd64", "dll"),
            &plugin_loaded,
            &cancel,
        )
        .await
        .unwrap_err();
        assert!(matches!(failure, RuntimeError::PluginStoreLoadedLocked(_)));
        assert_eq!(std::fs::read(&path).unwrap(), b"old-library");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        loaded.store(false, Ordering::SeqCst);
        let (_, skipped, overwritten) = install_archive(
            archive,
            "fixture",
            "1.0",
            directory.path(),
            ("windows", "amd64", "dll"),
            &plugin_loaded,
            &cancel,
        )
        .await
        .unwrap();
        assert!(!skipped && overwritten);
        assert_eq!(std::fs::read(path).unwrap(), b"new-library");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn legacy_registry_install_and_resolved_auth_keep_their_authorities() {
        use std::io::Write;
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };
        let directory = tempfile::tempdir().unwrap();
        let (os, arch, ext) = platform();
        let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
        writer
            .start_file(
                format!("fixture.{ext}"),
                zip::write::SimpleFileOptions::default().unix_permissions(0o751),
            )
            .unwrap();
        writer.write_all(b"package-library").unwrap();
        let bytes = writer.finish().unwrap().into_inner();
        let hash = format!("{:x}", Sha256::digest(&bytes));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let artifact = json!({"goos":os,"goarch":arch,"url":format!("{base}/artifact"),"sha256":hash,"size":bytes.len()});
        let mut queried_artifact = artifact.clone();
        queried_artifact["url"] = json!(format!("{base}/artifact?download=1"));
        let registry = json!({"schema_version":2,"plugins":[{"id":"fixture","version":"2.0","install":{"type":"direct","artifacts":[]},"versions":[
            {"version":"1.0","install":{"type":"direct","artifacts":[artifact.clone()]}},
            {"version":"0.9","install":{"artifacts":[artifact]}},
            {"version":"0.8","install":{"type":"direct","artifacts":[queried_artifact]}}
        ]}]});
        let server = tokio::spawn(async move {
            for path in [
                "/registry",
                "/artifact",
                "/registry",
                "/artifact",
                "/registry",
                "/artifact?download=1",
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut input = Vec::new();
                while !input.windows(4).any(|v| v == b"\r\n\r\n") {
                    socket.read_buf(&mut input).await.unwrap();
                }
                assert!(input.starts_with(format!("GET {path} ").as_bytes()));
                let body = if input.starts_with(b"GET /registry ") {
                    serde_json::to_vec(&registry).unwrap()
                } else {
                    assert!(path.starts_with("/artifact"));
                    bytes.clone()
                };
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                socket.write_all(&body).await.unwrap();
            }
        });
        let mut config = json!({"proxy-url":"direct","plugins":{"configs":{"fixture":{"enabled":true,"store":{"schema-version":2,"version":"v1.0","source-url":format!("{base}/registry"),"install":{"type":"direct"}}}},"store-auth":[{"match":base,"type":"none","allow-insecure":true}]}});
        let transport = Transport::new(Default::default()).unwrap();
        for version in ["v1.0", "v0.9", "v0.8"] {
            config["plugins"]["configs"]["fixture"]["store"]["version"] = json!(version);
            let items = legacy_items(&config).unwrap();
            let (path, skipped, overwritten) = install(
                &config,
                &items[0]["manifest"],
                &Value::Null,
                None,
                directory.path(),
                &transport,
                false,
                &CancellationToken::new(),
            )
            .await
            .unwrap();
            assert!(!skipped && !overwritten);
            assert_eq!(std::fs::read(path).unwrap(), b"package-library");
        }
        server.await.unwrap();
        let auth=auths(&json!([{"match":"https://api.github.com/repos/acme/","type":" HEADER ","apply_to":[" Artifact "],"header_name":"x-fixture","header_value":STANDARD.encode(b"resolved")}])).unwrap();
        let url = Url::parse("https://api.github.com/repos/acme/repo/releases/assets/1").unwrap();
        let config = json!({"plugins":{"store-auth":[{"match":"https://api.github.com","type":"bearer","token-env":"OXY_UNUSED_PLUGIN_TOKEN"}]}});
        assert_eq!(
            request_headers(&config, &url, "artifact", &auth, true).unwrap()["x-fixture"],
            "resolved"
        );
        assert!(
            request_headers(
                &config,
                &Url::parse("https://unrelated.example/archive").unwrap(),
                "artifact",
                &auth,
                true
            )
            .unwrap()
            .is_empty()
        );
        let manifest = json!({"id":"fixture","version":"v1.0","release_tag":"v1.0","repository":"https://github.com/acme/repo"});
        validate_manifest(&manifest, true).unwrap();
    }
    #[test]
    fn ordinary_direct_artifacts_allow_queries_but_pinned_manifests_remain_strict() {
        let mut manifest = json!({"id":"fixture","version":"1.0","schema_version":2,"install":{"type":"direct","artifacts":[{"goos":"linux","goarch":"amd64","url":"https://example.com/artifact?download=1","sha256":"a".repeat(64),"size":1}]}});
        validate_manifest(&manifest, false).unwrap();
        assert!(validate_manifest(&manifest, true).is_err());
        manifest["install"]["artifacts"][0]["url"] = json!("https://example.com/artifact");
        validate_manifest(&manifest, true).unwrap();
        for key in [
            "token",
            "access_token",
            "access_key",
            "secret",
            "secret_key",
            "api_key",
        ] {
            manifest["install"]["artifacts"][0]["url"] =
                json!(format!("https://example.com/artifact?{key}=secret"));
            assert!(validate_manifest(&manifest, false).is_err());
            assert!(validate_manifest(&manifest, true).is_err());
        }
    }

    #[tokio::test]
    async fn release_asset_missing_api_credential_falls_back_without_bypassing_selected_auth() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let missing_env = format!("OXY_MISSING_PLUGIN_TOKEN_{}", uuid::Uuid::new_v4().simple());
        assert!(std::env::var_os(&missing_env).is_none());
        let mut config = json!({"proxy-url":"direct","plugins":{"store-auth":[
            {"match":format!("{base}/api"),"type":"bearer","token-env":missing_env,"allow-insecure":true},
            {"match":format!("{base}/public"),"type":"none","allow-insecure":true}
        ]}});
        let mut asset = json!({"url":format!("{base}/api/asset"),"browser_download_url":format!("{base}/public/asset")});
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut input = Vec::new();
            while !input.windows(4).any(|v| v == b"\r\n\r\n") {
                assert_ne!(socket.read_buf(&mut input).await.unwrap(), 0);
            }
            assert!(input.starts_with(b"GET /public/asset "));
            assert!(
                !String::from_utf8(input)
                    .unwrap()
                    .to_ascii_lowercase()
                    .contains("authorization:")
            );
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\npackage",
                )
                .await
                .unwrap();
        });
        let transport = Transport::new(Default::default()).unwrap();
        let cancel = CancellationToken::new();
        assert_eq!(
            download_asset(&config, &asset, &[], None, &transport, &cancel)
                .await
                .unwrap(),
            b"package"
        );
        server.await.unwrap();

        asset["browser_download_url"] = json!("");
        let err = download_asset(&config, &asset, &[], None, &transport, &cancel)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("missing token-env"));
        asset["browser_download_url"] = json!(format!("{base}/public/asset"));
        config["plugins"]["store-auth"][1]["type"] = json!("bearer");
        config["plugins"]["store-auth"][1]["token-env"] = json!(missing_env);
        let err = download_asset(&config, &asset, &[], None, &transport, &cancel)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("missing token-env"));
        asset["browser_download_url"] = json!(format!("{base}/public/asset?token=secret"));
        let err = download_asset(&config, &asset, &[], None, &transport, &cancel)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("sensitive query"));
    }

    #[test]
    fn github_cooldown_preserves_later_rejection_across_success() {
        let key = uuid::Uuid::new_v4().to_string();
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("60"));
        assert!(github_observe(&key, http::StatusCode::TOO_MANY_REQUESTS, &headers, &[]).is_err());
        let first = GITHUB_COOLDOWNS.lock().unwrap()[&key].retry_at;
        github_observe(&key, http::StatusCode::OK, &HeaderMap::new(), &[]).unwrap();
        assert_eq!(GITHUB_COOLDOWNS.lock().unwrap()[&key].retry_at, first);
        GITHUB_COOLDOWNS.lock().unwrap().remove(&key);
    }
    #[tokio::test]
    async fn status_failure_retains_finalized_task_for_reconnect_without_reexecution() {
        use crate::home::{
            HomeConfig,
            resp::{Connection, Frame},
        };
        use tokio::{io::AsyncWriteExt, net::TcpListener, sync::oneshot};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let authority = listener.local_addr().unwrap().to_string();
        let cancel = CancellationToken::new();
        let failed = cancel.clone();
        let (first, first_rx) = oneshot::channel();
        let peer = tokio::spawn(async move {
            let mut first = Some(first);
            let mut payloads = Vec::new();
            for index in 0..2 {
                let (socket, _) = listener.accept().await.unwrap();
                let mut connection = Connection::new(socket);
                let Frame::Array(Some(args)) = connection.receive().await.unwrap() else {
                    panic!()
                };
                let args: Vec<_> = args
                    .into_iter()
                    .map(|arg| arg.bytes().unwrap().unwrap())
                    .collect();
                assert_eq!(args[0], "RPUSH");
                assert_eq!(args[1], "plugin-status");
                payloads.push(args[2].clone());
                if index == 0 {
                    failed.cancel();
                    first.take().unwrap().send(()).unwrap();
                } else {
                    connection.stream.write_all(b":1\r\n").await.unwrap();
                }
            }
            payloads
        });
        let transport = Arc::new(Transport::new(Default::default()).unwrap());
        let client = HomeClient::new(HomeConfig::new(authority), transport);
        let mut report = report("plugin-delete", "delete");
        report["task_id"] = json!(7);
        report["plugins"] = json!([{"id":"fixture","install_status":"deleted"}]);
        finish(&mut report, None);
        let key = json!({"revision":1});
        let mut sync = HomePlugins {
            pending: Some((key.clone(), [report].into())),
            ..Default::default()
        };
        let finalization = sync.finalize(&client, "node-a", &cancel);
        let (result, ()) = tokio::join!(finalization, async { first_rx.await.unwrap() });
        assert!(result.is_err());
        assert!(sync.synced.is_none());
        assert_eq!(sync.pending.as_ref().unwrap().1.len(), 1);
        let next = client.new_lifetime(None);
        sync.finalize(&next, "node-a", &CancellationToken::new())
            .await
            .unwrap();
        assert!(sync.pending.is_none());
        assert_eq!(sync.synced, Some(key));
        let payloads = peer.await.unwrap();
        assert_eq!(payloads[0], payloads[1]);
    }
}
