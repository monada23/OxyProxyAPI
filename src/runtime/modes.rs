use super::{
    Result, RuntimeError,
    cli::CliOptions,
    credentials::Credentials,
    oauth::{OAuthManager, OAuthSpec},
};
use crate::{core::CredentialSnapshot, transport::ProxyConfig};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::Html,
    routing::get,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommandMode {
    VertexImport,
    SiwcBind,
    BrowserLogin(&'static str),
    DeviceLogin(&'static str),
    Discover,
    Tui,
    Server,
}
impl CliOptions {
    pub fn mode(&self) -> CommandMode {
        if self.discover_subcommand || self.boolean("discover") || self.boolean("discover-json") {
            return CommandMode::Discover;
        }
        if !self.string("vertex-import").is_empty() {
            return CommandMode::VertexImport;
        }
        if !self.string("siwc-bind").is_empty() {
            return CommandMode::SiwcBind;
        }
        for (flag, mode) in [
            (
                "antigravity-login",
                CommandMode::BrowserLogin("antigravity"),
            ),
            ("codex-login", CommandMode::BrowserLogin("codex")),
            ("codex-device-login", CommandMode::DeviceLogin("codex")),
            ("claude-login", CommandMode::BrowserLogin("claude")),
            ("kimi-login", CommandMode::DeviceLogin("kimi")),
            ("kimi-ai-login", CommandMode::DeviceLogin("kimi-ai")),
            ("xai-login", CommandMode::DeviceLogin("xai")),
            ("copilot-login", CommandMode::DeviceLogin("copilot")),
            ("devin-login", CommandMode::BrowserLogin("devin")),
            ("meta-login", CommandMode::DeviceLogin("meta")),
        ] {
            if self.boolean(flag) {
                return mode;
            }
        }
        if self.boolean("tui") {
            CommandMode::Tui
        } else {
            CommandMode::Server
        }
    }
}

pub async fn import_vertex(
    store: &Credentials,
    path: &Path,
    prefix: &str,
) -> Result<Arc<CredentialSnapshot>> {
    let mut account: Value = serde_json::from_slice(&std::fs::read(path)?)?;
    let object = account.as_object_mut().ok_or_else(|| {
        RuntimeError::Invalid("vertex-import: service account must be an object".into())
    })?;
    let key = object
        .get("private_key")
        .and_then(Value::as_str)
        .ok_or_else(|| RuntimeError::Invalid("vertex-import: private_key missing".into()))?
        .replace("\\n", "\n");
    let key = btls::pkey::PKey::private_key_from_pem(key.trim().as_bytes())
        .map_err(|_| RuntimeError::Invalid("vertex-import: invalid private_key".into()))?
        .rsa()
        .map_err(|_| RuntimeError::Invalid("vertex-import: private_key is not RSA".into()))?;
    object.insert(
        "private_key".into(),
        json!(
            String::from_utf8(
                key.private_key_to_pem()
                    .map_err(|error| RuntimeError::Invalid(error.to_string()))?
            )
            .map_err(|_| RuntimeError::Invalid("invalid private key encoding".into()))?
        ),
    );
    let project = account["project_id"]
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            RuntimeError::Invalid(
                "vertex-import: project_id missing in service account json".into(),
            )
        })?;
    let email = account["client_email"].as_str().unwrap_or_default().trim();
    let prefix = prefix.trim().trim_matches('/');
    if prefix.contains('/') {
        return Err(RuntimeError::Invalid(
            "vertex-import: prefix must be a single segment".into(),
        ));
    }
    let sanitize = |value: &str| {
        value
            .trim()
            .replace(['/', '\\', ':'], "_")
            .replace(' ', "-")
    };
    let name = format!(
        "vertex-{}{}.json",
        if prefix.is_empty() {
            String::new()
        } else {
            format!("{}-", sanitize(prefix))
        },
        sanitize(project)
    );
    let label = if email.is_empty() {
        project.to_owned()
    } else {
        format!("{project} ({email})")
    };
    let value = json!({"type":"vertex","project_id":project,"email":email,"location":"global","prefix":prefix,"label":label,"service_account":account});
    store.save_authoritative(&name, &value).await?;
    store
        .snapshot()
        .iter()
        .find(|auth| auth.file_name.as_ref() == name)
        .cloned()
        .ok_or(RuntimeError::StaleCredential)
}

struct FlowGuard {
    manager: Arc<OAuthManager>,
    state: String,
}
impl Drop for FlowGuard {
    fn drop(&mut self) {
        self.manager.cancel(&self.state);
    }
}
#[derive(Clone)]
struct CallbackState {
    expected: String,
    sender: Arc<Mutex<Option<oneshot::Sender<BTreeMap<String, String>>>>>,
}
async fn receive_callback(
    State(callback): State<CallbackState>,
    Query(parameters): Query<BTreeMap<String, String>>,
) -> (StatusCode, Html<&'static str>) {
    if parameters.get("state") != Some(&callback.expected) {
        return (StatusCode::BAD_REQUEST, Html("Invalid OAuth state"));
    }
    if !parameters.contains_key("code") && !parameters.contains_key("error") {
        return (
            StatusCode::BAD_REQUEST,
            Html("Missing authorization response"),
        );
    }
    match callback
        .sender
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .take()
    {
        Some(sender) => {
            let _ = sender.send(parameters);
            (
                StatusCode::OK,
                Html("Authentication received. You may close this window."),
            )
        }
        None => (
            StatusCode::CONFLICT,
            Html("Authorization response already received"),
        ),
    }
}
fn launch_browser(url: &str) -> Result<()> {
    #[cfg(target_os = "macos")]
    let mut command = std::process::Command::new("open");
    #[cfg(target_os = "windows")]
    let mut command = {
        let mut command = std::process::Command::new("rundll32");
        command.arg("url.dll,FileProtocolHandler");
        command
    };
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    let mut command = std::process::Command::new("xdg-open");
    command
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|mut child| {
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        })
        .map_err(RuntimeError::from)
}

pub struct LoginOptions {
    pub no_browser: bool,
    pub callback_port: Option<u16>,
    pub proxy: ProxyConfig,
    pub saved_proxy: Option<String>,
}
impl LoginOptions {
    pub fn from_cli(options: &CliOptions, config: &Value) -> Result<Self> {
        let port = options.integer("oauth-callback-port");
        let callback_port = if port == 0 {
            None
        } else {
            Some(
                u16::try_from(port)
                    .ok()
                    .filter(|port| *port > 0)
                    .ok_or_else(|| RuntimeError::Invalid("invalid OAuth callback port".into()))?,
            )
        };
        let raw = options.string("login-proxy").trim();
        let effective = if raw.is_empty() {
            config["proxy-url"].as_str().unwrap_or_default().trim()
        } else {
            raw
        };
        let proxy = if effective.is_empty() {
            ProxyConfig::Inherit
        } else if matches!(effective, "direct" | "none") {
            ProxyConfig::Direct
        } else {
            let url = url::Url::parse(effective)
                .map_err(|_| RuntimeError::Invalid("invalid login proxy URL".into()))?;
            if !matches!(url.scheme(), "http" | "https" | "socks5" | "socks5h")
                || url.host_str().is_none()
            {
                return Err(RuntimeError::Invalid("unsupported login proxy URL".into()));
            }
            ProxyConfig::Explicit(Arc::from(effective))
        };
        Ok(Self {
            no_browser: options.boolean("no-browser"),
            callback_port,
            proxy,
            saved_proxy: (!raw.is_empty()).then(|| raw.to_owned()),
        })
    }
}

pub async fn browser_login(
    manager: Arc<OAuthManager>,
    store: Arc<Credentials>,
    provider: &str,
    config: &Value,
    options: &LoginOptions,
    siwc_target: Option<&str>,
    cancel: CancellationToken,
    emit: impl Fn(&str),
) -> Result<Arc<CredentialSnapshot>> {
    let (spec, default_redirect) = if siwc_target.is_some() {
        (None, "http://127.0.0.1:1455/auth/callback".to_owned())
    } else {
        let (spec, redirect) = OAuthSpec::provider(provider, config)?;
        (Some(spec), redirect)
    };
    let mut redirect = url::Url::parse(&default_redirect)
        .map_err(|_| RuntimeError::Invalid("invalid OAuth callback URL".into()))?;
    if let Some(port) = options.callback_port {
        redirect
            .set_port(Some(port))
            .map_err(|_| RuntimeError::Invalid("invalid OAuth callback port".into()))?;
    }
    let listener = tokio::net::TcpListener::bind((
        "127.0.0.1",
        redirect.port_or_known_default().unwrap_or(80),
    ))
    .await?;
    let (state, url) = if let Some(target) = siwc_target {
        let path = if Path::new(target).is_absolute() {
            PathBuf::from(target)
        } else {
            store.directory().join(target)
        };
        let root = store.directory().canonicalize()?;
        let path = path.canonicalize()?;
        if path.parent() != Some(root.as_path()) {
            return Err(RuntimeError::Invalid(
                "siwc-bind: credential must belong to auth-dir".into(),
            ));
        }
        let value: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        if value["type"].as_str() != Some("codex")
            || ["access_token", "refresh_token"].iter().any(|field| {
                !value[*field]
                    .as_str()
                    .is_some_and(|value| !value.trim().is_empty())
            })
        {
            return Err(RuntimeError::Invalid(
                "siwc-bind: incomplete Codex credential".into(),
            ));
        }
        if value["siwc"]
            .get("client_id")
            .is_some_and(|value| !value.is_string())
        {
            return Err(RuntimeError::Invalid(
                "siwc-bind: invalid saved registration".into(),
            ));
        }
        let device = value["siwc"]["device_id"]
            .as_str()
            .and_then(|value| uuid::Uuid::parse_str(value).ok())
            .unwrap_or_else(uuid::Uuid::new_v4)
            .to_string();
        manager.begin_siwc(
            &device,
            value["siwc"]["client_id"].as_str(),
            Some(redirect.to_string()),
        )?
    } else {
        manager.begin(spec.expect("provider specification"), redirect.to_string())?
    };
    let _guard = FlowGuard {
        manager: manager.clone(),
        state: state.clone(),
    };
    let (sender, receiver) = oneshot::channel();
    let callback = CallbackState {
        expected: state.clone(),
        sender: Arc::new(Mutex::new(Some(sender))),
    };
    let stop = cancel.child_token();
    let stopped = stop.clone();
    let app = axum::Router::new()
        .route(redirect.path(), get(receive_callback))
        .with_state(callback);
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
    });
    emit(&format!("Open this URL to authenticate:\n{url}"));
    if !options.no_browser {
        if let Err(error) = launch_browser(&url) {
            emit(&format!("Could not open browser: {error}"));
        }
    }
    let result=async{let parameters=tokio::select!{_=cancel.cancelled()=>return Err(RuntimeError::Invalid("OAuth login cancelled".into())),result=tokio::time::timeout(Duration::from_secs(600),receiver)=>result.map_err(|_|RuntimeError::Invalid("OAuth login timed out".into()))?.map_err(|_|RuntimeError::Invalid("OAuth callback closed".into()))?};
        let value=manager.callback_parameters(&state,&parameters,options.proxy.clone()).await?;
        if let Some(target)=siwc_target{store.bind_siwc(target,&value).await}else{store.save_login(value,options.saved_proxy.as_deref()).await}
    }.await;
    stop.cancel();
    server.await??;
    result
}

pub async fn device_login(
    manager: Arc<OAuthManager>,
    store: Arc<Credentials>,
    provider: &str,
    options: &LoginOptions,
    cancel: CancellationToken,
    emit: impl Fn(&str),
) -> Result<Arc<CredentialSnapshot>> {
    let device = manager
        .start_device(provider, options.proxy.clone(), &cancel)
        .await?;
    let _guard = FlowGuard {
        manager: manager.clone(),
        state: device.state.clone(),
    };
    emit(&format!(
        "Open {} and enter code: {}",
        device.verification_uri, device.user_code
    ));
    let url = if device.verification_uri_complete.is_empty() {
        &device.verification_uri
    } else {
        &device.verification_uri_complete
    };
    if !options.no_browser {
        if let Err(error) = launch_browser(url) {
            emit(&format!("Could not open browser: {error}"));
        }
    }
    let value = manager.poll_device(device, options.proxy.clone()).await?;
    store
        .save_login(value, options.saved_proxy.as_deref())
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn command_precedence_and_proxy_validation() {
        let options = CliOptions::parse(
            ["-codex-login", "-claude-login"].map(str::to_owned),
            &BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(options.mode(), CommandMode::BrowserLogin("codex"));
        let options = CliOptions::parse(
            ["-codex-login", "-discover-json"].map(str::to_owned),
            &BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(options.mode(), CommandMode::Discover);
        let options = CliOptions::parse(
            ["-login-proxy", "file:///private"].map(str::to_owned),
            &BTreeMap::new(),
        )
        .unwrap();
        assert!(LoginOptions::from_cli(&options, &json!({})).is_err());
    }
}
