use super::{Environment, Result, RuntimeError};
use crate::{
    config::Config,
    http::common::serve_file,
    transport::{ConnectionPool, ProxyConfig, Transport, TransportProfile, TransportRequest},
};
use axum::{
    Router,
    extract::{Request, State},
    response::{IntoResponse, Response},
    routing::get,
};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

const RELEASE: &str = "https://api.github.com/repos/monada23/OxyProxyAPI-WebUI/releases/latest";
const FALLBACK: &str = "https://cpamc.router-for.me/";
const MAX: usize = 50 << 20;
pub struct Frontend {
    config: Arc<RwLock<Arc<Config>>>,
    transport: Arc<Transport>,
    path: PathBuf,
    sync: Mutex<Option<tokio::time::Instant>>,
    github_token: Option<String>,
}
impl Frontend {
    pub fn new(
        config: Arc<RwLock<Arc<Config>>>,
        transport: Arc<Transport>,
        path: &Path,
        env: &Environment,
    ) -> Arc<Self> {
        let path = if let Some(value) = env
            .0
            .get("MANAGEMENT_STATIC_PATH")
            .filter(|value| !value.trim().is_empty())
        {
            let path = PathBuf::from(value.trim());
            if path
                .file_name()
                .is_some_and(|name| name.eq_ignore_ascii_case("management.html"))
            {
                path
            } else {
                path.join("management.html")
            }
        } else {
            let root = env
                .lookup("WRITABLE_PATH")
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    if path.is_dir() {
                        path.to_path_buf()
                    } else {
                        path.parent().unwrap_or(Path::new(".")).to_path_buf()
                    }
                });
            root.join("static/management.html")
        };
        Arc::new(Self {
            config,
            transport,
            path,
            sync: Mutex::new(None),
            github_token: env.lookup("GITHUB_TOKEN").or_else(|| {
                env.lookup("GITSTORE_GIT_URL")
                    .filter(|url| url.to_ascii_lowercase().contains("github.com"))
                    .and_then(|_| env.lookup("GITSTORE_GIT_TOKEN"))
            }),
        })
    }
    pub fn routes(self: &Arc<Self>) -> Router {
        Router::new()
            // The source registers GET only; Axum's get helper otherwise treats HEAD as GET.
            .route(
                "/management.html",
                get(serve).head(|| async { StatusCode::NOT_FOUND }),
            )
            .with_state(self.clone())
    }
    pub async fn updater(self: Arc<Self>, cancel: CancellationToken) {
        loop {
            let config = self
                .config
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if !disabled(&config)
                && config
                    .value
                    .pointer("/remote-management/disable-auto-update-panel")
                    != Some(&Value::Bool(true))
            {
                tokio::select! { _=cancel.cancelled()=>return, _=self.ensure()=>{} }
            }
            tokio::select! { _=cancel.cancelled()=>return, _=tokio::time::sleep(Duration::from_secs(3*3600))=>{} }
        }
    }
    async fn fetch(&self, raw: &str, config: &Config, release: bool) -> Result<Bytes> {
        // Go's client timeout covers redirects and the complete response body together.
        tokio::time::timeout(Duration::from_secs(15), async {
            let mut url =
                url::Url::parse(raw).map_err(|_| error("invalid management download URL"))?;
            let initial_host = url.host_str().unwrap_or_default().to_owned();
            let mut headers = HeaderMap::new();
            headers.insert(
                "user-agent",
                HeaderValue::from_static("CLIProxyAPI-management-updater"),
            );
            if release {
                headers.insert(
                    "accept",
                    HeaderValue::from_static("application/vnd.github+json"),
                );
                if url.scheme() == "https"
                    && url.host_str() == Some("api.github.com")
                    && url.port_or_known_default() == Some(443)
                    && url.username().is_empty()
                    && url.password().is_none()
                {
                    if let Some(token) = config.value["github-token"]
                        .as_str()
                        .map(str::trim)
                        .filter(|token| !token.is_empty())
                        .or(self.github_token.as_deref())
                    {
                        headers.insert(
                            "authorization",
                            HeaderValue::from_str(&format!("Bearer {token}"))
                                .map_err(|_| error("invalid management GitHub token header"))?,
                        );
                    }
                }
            }
            let proxy = match config.value["proxy-url"]
                .as_str()
                .unwrap_or_default()
                .trim()
            {
                "" => ProxyConfig::Inherit,
                "direct" | "none" => ProxyConfig::Direct,
                proxy => ProxyConfig::Explicit(Arc::from(proxy)),
            };
            for requests in 1..=10 {
                if !matches!(url.scheme(), "http" | "https") {
                    return Err(error("unsupported management download URL scheme"));
                }
                let response = self
                    .transport
                    .send(TransportRequest {
                        method: Method::GET,
                        uri: url
                            .as_str()
                            .parse()
                            .map_err(|_| error("invalid management download URL"))?,
                        headers: headers.clone(),
                        ordered_headers: vec![],
                        body: Bytes::new(),
                        profile: TransportProfile::Standard,
                        proxy: proxy.clone(),
                        tls: None,
                        pool: ConnectionPool::Shared,
                        timeout: None,
                    })
                    .await
                    .map_err(|_| error("management download request failed"))?;
                if matches!(response.status.as_u16(), 301 | 302 | 303 | 307 | 308) {
                    if let Some(location) =
                        response.headers.get("location").filter(|v| !v.is_empty())
                    {
                        let next = url
                            .join(
                                location
                                    .to_str()
                                    .map_err(|_| error("invalid management redirect location"))?,
                            )
                            .map_err(|_| error("invalid management redirect location"))?;
                        if requests == 10 {
                            return Err(error("stopped after 10 redirects"));
                        }
                        redirect_headers(&mut headers, &initial_host, &mut url, &next)?;
                        url = next;
                        continue;
                    }
                }
                if !response.status.is_success() {
                    return Err(error(format!(
                        "management asset download returned {}",
                        response.status
                    )));
                }
                return axum::body::to_bytes(response.body, MAX)
                    .await
                    .map_err(|_| error("failed to read management download body"));
            }
            unreachable!("redirect limit returns before another request")
        })
        .await
        .map_err(|_| error("management download timed out"))?
    }
    async fn ensure(&self) {
        let config = self
            .config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let repo = config
            .value
            .pointer("/remote-management/panel-github-repository")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let release = release_url(repo);
        self.sync_asset(&config, &release, release_fallback(&release))
            .await;
    }
    async fn sync_asset(&self, config: &Config, release_url: &str, fallback: Option<&str>) {
        let mut last = self.sync.lock().await;
        if last.is_some_and(|time| time.elapsed() < Duration::from_secs(30)) {
            return;
        }
        *last = Some(tokio::time::Instant::now());
        let missing = !self.path.exists();
        let result = async {
            let bytes = self.fetch(release_url, config, true).await?;
            let release: Value = serde_json::from_slice(&bytes)?;
            let asset = release["assets"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|asset| {
                    asset["name"]
                        .as_str()
                        .is_some_and(|name| name.eq_ignore_ascii_case("management.html"))
                })
                .ok_or_else(|| error("management asset not found in release"))?;
            let digest = asset["digest"].as_str().unwrap_or_default().trim();
            let digest = digest
                .split_once(':')
                .map_or(digest, |(_, hash)| hash)
                .trim()
                .to_ascii_lowercase();
            if !digest.is_empty() {
                if let Ok(local) = tokio::fs::read(&self.path).await {
                    if format!("{:x}", Sha256::digest(local)) == digest {
                        tracing::debug!("management asset is already up to date");
                        return Ok(None);
                    }
                }
            }
            let bytes = self
                .fetch(
                    asset["browser_download_url"]
                        .as_str()
                        .ok_or_else(|| error("missing management download URL"))?,
                    config,
                    false,
                )
                .await?;
            if !digest.is_empty() && format!("{:x}", Sha256::digest(&bytes)) != digest {
                return Err(error("management asset digest mismatch"));
            }
            Ok::<_, RuntimeError>(Some(bytes))
        }
        .await;
        let bytes = match result {
            Ok(bytes) => bytes,
            Err(error) => {
                if error.to_string().contains("digest mismatch") {
                    tracing::error!("management asset digest mismatch; aborting update for safety");
                    return;
                }
                tracing::warn!(%error, "management asset update failed");
                if !missing {
                    return;
                }
                let Some(fallback) = fallback else {
                    return;
                };
                match self.fetch(fallback, config, false).await {
                    Ok(bytes) => {
                        tracing::warn!(
                            "management asset downloaded from fallback without digest verification"
                        );
                        Some(bytes)
                    }
                    Err(error) => {
                        tracing::warn!(%error, "management fallback download failed");
                        return;
                    }
                }
            }
        };
        if let Some(bytes) = bytes {
            let path = self.path.clone();
            let result = tokio::task::spawn_blocking(move || {
                use std::io::Write;
                let parent = path
                    .parent()
                    .ok_or_else(|| error("management asset path has no parent"))?;
                let mut directory = std::fs::DirBuilder::new();
                directory.recursive(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    directory.mode(0o755);
                }
                directory.create(parent)?;
                let temporary = parent.join(format!("management-{}.html", uuid::Uuid::new_v4()));
                let result = (|| {
                    let mut file = super::super::secure_options()
                        .write(true)
                        .create_new(true)
                        .open(&temporary)?;
                    file.write_all(&bytes)?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        file.set_permissions(std::fs::Permissions::from_mode(0o644))?;
                    }
                    file.sync_all()?;
                    drop(file);
                    std::fs::rename(&temporary, &path)?;
                    std::fs::File::open(parent)?.sync_all()?;
                    Ok::<_, RuntimeError>(())
                })();
                if result.is_err() {
                    let _ = std::fs::remove_file(temporary);
                }
                result
            })
            .await;
            if matches!(result, Ok(Ok(()))) {
                tracing::info!("management asset updated successfully");
            } else {
                tracing::warn!("failed to persist management asset");
            }
        }
    }
}
fn redirect_headers(
    headers: &mut HeaderMap,
    initial_host: &str,
    previous: &mut url::Url,
    next: &url::Url,
) -> Result<()> {
    let host = next.host_str().unwrap_or_default();
    // Match net/http: once authority trust is lost, never restore sensitive headers.
    if host != initial_host
        && (host.contains([':', '%'])
            || !host
                .strip_suffix(initial_host)
                .is_some_and(|prefix| prefix.ends_with('.')))
    {
        for name in ["authorization", "www-authenticate", "cookie", "cookie2"] {
            headers.remove(name);
        }
    }
    headers.remove("referer");
    if previous.scheme() != "https" || next.scheme() != "http" {
        let _ = previous.set_username("");
        let _ = previous.set_password(None);
        headers.insert(
            "referer",
            HeaderValue::from_str(previous.as_str())
                .map_err(|_| error("invalid management redirect referer"))?,
        );
    }
    Ok(())
}
async fn serve(State(frontend): State<Arc<Frontend>>, request: Request) -> Response {
    let config = frontend
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    if disabled(&config) {
        return StatusCode::NOT_FOUND.into_response();
    }
    match tokio::fs::metadata(&frontend.path).await {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // Source downloads are detached from the incoming browser request.
            let task = tokio::spawn({
                let frontend = frontend.clone();
                async move {
                    frontend.ensure().await;
                }
            });
            let _ = task.await;
            match tokio::fs::metadata(&frontend.path).await {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return StatusCode::NOT_FOUND.into_response();
                }
                Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            }
        }
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
    serve_file(request, &frontend.path).await
}
fn disabled(config: &Config) -> bool {
    config.value.pointer("/home/enabled") == Some(&Value::Bool(true))
        || config
            .value
            .pointer("/remote-management/disable-control-panel")
            == Some(&Value::Bool(true))
}
fn release_fallback(release: &str) -> Option<&'static str> {
    let endpoint = release
        .split(['?', '#'])
        .next()
        .unwrap_or(release)
        .trim_end_matches('/');
    let endpoint = endpoint
        .strip_prefix("https://")
        .or_else(|| endpoint.strip_prefix("http://"))
        .unwrap_or(endpoint);
    let default = RELEASE
        .strip_prefix("https://")
        .expect("HTTPS release default");
    (!endpoint.eq_ignore_ascii_case(default)).then_some(FALLBACK)
}

pub fn release_url(repo: &str) -> String {
    let Ok(mut url) = url::Url::parse(repo.trim()) else {
        return RELEASE.into();
    };
    match url
        .host_str()
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "api.github.com" => {
            let path = url.path().trim_end_matches('/');
            if !path.to_ascii_lowercase().ends_with("/releases/latest") {
                url.set_path(&format!("{path}/releases/latest"));
            }
            url.to_string()
        }
        "github.com" => {
            let parts: Vec<_> = url.path().trim_matches('/').split('/').collect();
            if parts.len() >= 2 && !parts[0].is_empty() && !parts[1].is_empty() {
                format!(
                    "https://api.github.com/repos/{}/{}/releases/latest",
                    parts[0],
                    parts[1].trim_end_matches(".git")
                )
            } else {
                RELEASE.into()
            }
        }
        _ => RELEASE.into(),
    }
}
fn error(value: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Invalid(value.to_string())
}

#[cfg(test)]
#[path = "frontend_tests.rs"]
mod tests;
